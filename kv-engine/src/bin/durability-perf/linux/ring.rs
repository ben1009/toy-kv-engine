use super::*;
use io_uring::{IoUring, opcode, squeue, types};

struct Slot {
    buffer: Buffer,
    pending: Option<Pending>,
}

struct Pending {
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
                start: self.start,
                write_done: now,
                end: now,
            }))
        }
    }
}

// Consume a slot exactly once. A B write retains its slot until the matching
// sync completes. Only submit those syncs after validating the entire CQ batch.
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

pub(super) fn run(file: &File, range: Range, qd: usize, arm: Arm) -> Result<Measurement> {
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
    let mut samples = Vec::with_capacity(range.groups);
    let mut next = 0;
    let mut submitted = 0;
    let mut peak = 0;
    let mut retries = 0;
    let mut batch = Vec::with_capacity(qd);
    let mut failure = None;
    let before = Cpu::read()?;
    while samples.len() < range.groups {
        if failure.is_none() {
            for slot in &mut engine.slots {
                if slot.pending.is_some() || next == range.groups {
                    continue;
                }
                let offset = range.offset(next);
                slot.buffer.prepare(offset);
                let write = opcode::Write::new(fd, slot.buffer.bytes().as_ptr(), range.size as u32)
                    .offset(offset)
                    .rw_flags(if arm == Arm::C {
                        libc::RWF_DSYNC as types::RwFlags
                    } else {
                        0
                    })
                    .build();
                let pending = Pending {
                    id: next,
                    start: Instant::now(),
                    write_done: None,
                };
                let token = pending.token();
                slot.pending = Some(pending);
                enqueue(&mut engine.ring, write.user_data(token))?;
                next += 1;
            }
        }
        // Only the prefix accepted by the kernel contributes to submitted depth.
        // Remaining SQEs stay in the SQ for the next submit.
        while !engine.ring.submission().is_empty() {
            match engine.ring.submit() {
                Ok(0) => anyhow::bail!("no SQ progress"),
                Ok(n) => {
                    submitted += n;
                    peak = peak.max(submitted);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => retries += 1,
                Err(e) => return Err(e).context("submit SQEs"),
            }
        }
        if submitted == 0 {
            break;
        }
        batch.clear();
        let timeout = types::Timespec::new().sec(30);
        let args = types::SubmitArgs::new().timespec(&timeout);
        while batch.is_empty() {
            batch.extend(
                engine
                    .ring
                    .completion()
                    .map(|e| (e.user_data(), e.result(), Instant::now())),
            );
            if batch.is_empty() {
                match engine.ring.submitter().submit_with_args(1, &args) {
                    Ok(_) => (),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => retries += 1,
                    Err(e) => return Err(e).context("wait for CQE"),
                }
            }
        }
        ensure!(batch.len() <= submitted, "extra CQE");
        submitted -= batch.len();
        for &(token, result, now) in &batch {
            match reap(&mut engine.slots, arm, token, result, now) {
                Ok(Some(sample)) => samples.push(sample),
                Ok(None) => (),
                Err(e) => {
                    failure.get_or_insert(e);
                }
            }
        }
        if failure.is_some() {
            // Successful B writes in this batch have no sync in the kernel.
            // Drop just these reservations and keep draining older submissions.
            for slot in &mut engine.slots {
                if slot.pending.as_ref().is_some_and(|p| {
                    batch
                        .iter()
                        .any(|&(t, _, _)| t % 2 == 0 && t + 1 == p.token())
                }) {
                    slot.pending = None;
                }
            }
        } else if arm == Arm::B {
            for &(token, _, _) in &batch {
                if token % 2 == 0 {
                    let sync = opcode::Fsync::new(fd)
                        .flags(types::FsyncFlags::DATASYNC)
                        .build()
                        .user_data(token + 1);
                    enqueue(&mut engine.ring, sync)?;
                }
            }
        }
    }
    if let Some(e) = failure {
        return Err(e);
    }
    ensure!(
        samples.len() == range.groups
            && submitted == 0
            && engine.slots.iter().all(|s| s.pending.is_none()),
        "incomplete drain"
    );
    Ok(Measurement {
        samples,
        before,
        after: Cpu::read()?,
        peak_submitted: Some(peak),
        retries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn out_of_order_and_duplicate_cqes() -> Result<()> {
        let now = Instant::now();
        let mut slots = [0, 1].map(|id| Slot {
            buffer: Buffer::new(4096),
            pending: Some(Pending {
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
