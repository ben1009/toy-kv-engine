//! One RFC 037 cell per process. Only an unnamed scratch inode is written.
use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, OpenOptionsExt},
    },
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

mod direct;
mod metrics;
mod ring;
use direct::Buffer;
use metrics::{Counters, Sample};

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
enum Arm {
    /// Blocking pwrite and fdatasync.
    A,
    /// io_uring WRITE then DATASYNC FSYNC.
    B,
    /// io_uring WRITE with RWF_DSYNC.
    C,
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
enum SubmitMode {
    /// Submit each staged SQE immediately.
    Immediate,
    /// Drain ready CQEs and submit their generated SQEs together without waiting.
    CqBatch,
}

impl SubmitMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Immediate => "immediate",
            Self::CqBatch => "cq-batch",
        }
    }
}

#[derive(Parser, Debug)]
#[command(about = "Run a single direct I/O durability cell on an unnamed temporary file")]
struct Args {
    /// Existing scratch directory on the target filesystem.
    #[arg(long)]
    dir: PathBuf,
    #[arg(long, value_enum)]
    arm: Arm,
    #[arg(long, value_enum, default_value_t = SubmitMode::Immediate)]
    submit_mode: SubmitMode,
    #[arg(long, default_value_t = 1)]
    qd: usize,
    #[arg(long, default_value_t = 16)]
    group_kib: usize,
    /// Measured volume only. Use a small value for functional validation.
    #[arg(long, default_value_t = 1024)]
    mib: usize,
    /// Leave the measured range preallocated but unwritten before timing.
    #[arg(long)]
    unwritten: bool,
    /// Whole block device basename for write depth estimation. Repeat for striped members.
    #[arg(long = "device")]
    devices: Vec<String>,
}

#[derive(Clone, Copy)]
struct Range {
    base: u64,
    groups: usize,
    size: usize,
}

impl Range {
    fn offset(self, id: usize) -> u64 {
        self.base + id as u64 * self.size as u64
    }
}

fn layout(args: &Args) -> Result<(Range, Range)> {
    ensure!(matches!(args.qd, 1 | 2 | 4 | 8 | 16), "unsupported QD");
    ensure!(
        matches!(args.group_kib, 4 | 16),
        "group size must be 4 or 16 KiB"
    );
    ensure!(
        (1..=1024).contains(&args.mib),
        "measured MiB must be 1..=1024"
    );
    let size = args.group_kib * 1024;
    let warm = Range {
        base: 0,
        groups: 1024 * 1024 / size,
        size,
    };
    let measured = Range {
        base: warm.offset(warm.groups),
        groups: warm.groups * args.mib,
        size,
    };
    Ok((warm, measured))
}

fn blocking(file: &File, range: Range, qd: usize, devices: &[String]) -> Result<Measurement> {
    let next = AtomicUsize::new(0);
    let started = AtomicBool::new(false);
    // Closing a channel broadcasts even on early exit or thread creation
    // failure. No worker can strand peers at a fixed-size barrier.
    thread::scope(|scope| {
        let (start, go) = crossbeam_channel::bounded::<()>(0);
        let (ready, all_ready) = crossbeam_channel::bounded::<()>(0);
        let (done, all_done) = crossbeam_channel::bounded::<()>(0);
        let mut handles = Vec::new();
        for lane in 0..qd {
            let ready = ready.clone();
            let go = go.clone();
            let done = done.clone();
            let next = &next;
            let started = &started;
            handles.push(thread::Builder::new().spawn_scoped(scope, move || {
                let mut buffer = Buffer::new(range.size);
                let mut samples = Vec::with_capacity(range.groups / qd);
                drop(ready);
                let _ = go.recv();
                if !started.load(Ordering::Acquire) {
                    drop(done);
                    return Ok(samples);
                }
                let result = (|| -> Result<()> {
                    loop {
                        let id = next.fetch_add(1, Ordering::Relaxed);
                        if id >= range.groups {
                            break;
                        }
                        let offset = range.offset(id);
                        buffer.prepare(offset);
                        let start = Instant::now();
                        let written = file.write_at(buffer.bytes(), offset)?;
                        ensure!(written == range.size, "short pwrite at {offset}: {written}");
                        let write_done = Instant::now();
                        file.sync_data()?;
                        samples.push(Sample {
                            lane,
                            id,
                            start,
                            write_done,
                            end: Instant::now(),
                        });
                    }
                    Ok(())
                })();
                if result.is_err() {
                    next.store(range.groups, Ordering::Relaxed);
                }
                drop(done);
                result.map(|()| samples)
            })?);
        }
        drop(ready);
        drop(done);
        let _ = all_ready.recv();
        let before = Counters::read(devices);
        if before.is_ok() {
            started.store(true, Ordering::Release);
        }
        drop(start);
        let _ = all_done.recv();
        let after = Counters::read(devices)?;
        let mut samples = Vec::with_capacity(range.groups);
        for h in handles {
            samples.extend(h.join().map_err(|_| anyhow::anyhow!("worker panic"))??);
        }
        Ok(Measurement {
            samples,
            before: before?,
            after,
            peak_submitted: None,
            submit_syscalls: None,
            wait_syscalls: None,
            submitted_sqes: None,
            retries: 0,
        })
    })
}

struct Measurement {
    samples: Vec<Sample>,
    before: Counters,
    after: Counters,
    peak_submitted: Option<usize>,
    submit_syscalls: Option<u64>,
    wait_syscalls: Option<u64>,
    submitted_sqes: Option<u64>,
    retries: u64,
}

fn execute(args: &Args) -> Result<Value> {
    let (warm, measured) = layout(args)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_DIRECT | libc::O_TMPFILE)
        .open(&args.dir)
        .context("open O_TMPFILE with O_DIRECT on scratch filesystem")?;
    let alignment = direct::alignment(&file, measured.size)?;
    let end = measured.offset(measured.groups);
    // SAFETY: file owns a live descriptor and the validated range fits off_t.
    if unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, end as libc::off_t) } != 0 {
        return Err(io::Error::last_os_error()).context("preallocate scratch file");
    }
    let zero = Buffer::new(measured.size);
    let init_end = if args.unwritten { measured.base } else { end };
    for offset in (0..init_end).step_by(measured.size) {
        ensure!(
            file.write_at(zero.bytes(), offset)? == measured.size,
            "short initialization"
        );
    }
    file.sync_all()?;
    let run = |range| match args.arm {
        Arm::A => blocking(&file, range, args.qd, &args.devices),
        arm => ring::run(&file, range, args.qd, arm, args.submit_mode, &args.devices),
    };
    run(warm).context("primitive probe and warm-up")?;
    direct::verify(&file, warm)?;
    direct::check_extents(&file, measured, args.unwritten)?;
    let measurement = run(measured).context("measured I/O")?;
    direct::verify(&file, measured)?;
    let stats = metrics::summarize(measurement, measured, args.arm, args.qd)?;
    Ok(
        json!({"arm":format!("{:?}",args.arm),"submit_mode":(args.arm!=Arm::A).then(||args.submit_mode.as_str()),"qd":args.qd,"group_bytes":measured.size,
        "unwritten":args.unwritten,"warmup_bytes":measured.base,"alignment":alignment,
        "readback_groups":measured.groups,"direct":true,"metrics":stats}),
    )
}

pub(super) fn run() -> Result<()> {
    let args = Args::parse();
    println!("{}", execute(&args)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ranges_are_disjoint_and_bounded() {
        let mut args = Args::try_parse_from(["bench", "--dir", ".", "--arm", "b"]).unwrap();
        assert_eq!(args.submit_mode, SubmitMode::Immediate);
        let (w, m) = layout(&args).unwrap();
        assert_eq!(w.offset(w.groups), m.base);
        assert_eq!(m.groups, 65536);
        args.qd = 3;
        assert!(layout(&args).is_err());
        args.qd = 16;
        args.mib = 0;
        assert!(layout(&args).is_err());

        let batch = Args::try_parse_from([
            "bench",
            "--dir",
            ".",
            "--arm",
            "c",
            "--submit-mode",
            "cq-batch",
        ])
        .unwrap();
        assert_eq!(batch.submit_mode, SubmitMode::CqBatch);
    }
}
