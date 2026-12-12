use super::*;

pub(super) struct Cpu {
    process: f64,
    busy: u64,
}

fn busy_ticks(line: &str) -> Result<u64> {
    let ticks = line
        .split_whitespace()
        .skip(1)
        .take(7)
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(ticks.len() == 7, "missing host CPU counters");
    Ok(ticks[0] + ticks[1] + ticks[2] + ticks[5] + ticks[6])
}

impl Cpu {
    pub(super) fn read() -> Result<Self> {
        let stat = std::fs::read_to_string("/proc/stat")?;
        let busy = busy_ticks(stat.lines().next().context("empty /proc/stat")?)?;
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: ts is writable and the clock covers all process threads.
        if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut ts) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Self {
            busy,
            process: ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9,
        })
    }
}

pub(super) struct Sample {
    pub start: Instant,
    pub write_done: Instant,
    pub end: Instant,
}

fn latency(samples: &[Sample], get: impl Fn(&Sample) -> Duration) -> Value {
    let mut ns: Vec<_> = samples.iter().map(|s| get(s).as_nanos() as u64).collect();
    ns.sort_unstable();
    let percentile = |per_mille: usize| ns[(ns.len() * per_mille).div_ceil(1000) - 1];
    json!({"p50":percentile(500),"p99":percentile(990),"p999":percentile(999),"max":ns.last()})
}

pub(super) fn summarize(m: Measurement, range: Range, arm: Arm) -> Result<Value> {
    let s = &m.samples;
    ensure!(
        s.len() == range.groups && !s.is_empty(),
        "sample count mismatch"
    );
    let first = s.iter().map(|x| x.start).min().unwrap();
    let last = s.iter().map(|x| x.end).max().unwrap();
    let seconds = last.duration_since(first).as_secs_f64();
    ensure!(seconds > 0.0, "no elapsed time");
    let mib = (range.groups * range.size) as f64 / 1048576.0;
    let depth = s
        .iter()
        .map(|x| x.end.duration_since(x.start).as_secs_f64())
        .sum::<f64>()
        / seconds;
    // SAFETY: sysconf takes only the constant selector.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    ensure!(hz > 0, "unknown CLK_TCK");
    let busy = m
        .after
        .busy
        .checked_sub(m.before.busy)
        .context("host CPU counter regressed")?;
    Ok(json!({
        "groups":s.len(),"elapsed_seconds":seconds,"durable_mib_per_sec":mib/seconds,"groups_per_sec":s.len() as f64/seconds,
        "mean_group_depth":depth,"peak_submitted_unreaped_sqes":m.peak_submitted,
        "durable_ns":latency(s,|x|x.end-x.start),
        "write_ns":latency(s,|x|x.write_done-x.start),
        "sync_ns":(arm!=Arm::C).then(||latency(s,|x|x.end-x.write_done)),
        "process_cpu_seconds_per_gib":(m.after.process-m.before.process)*1024.0/mib,
        "host_busy_ticks":busy,"ticks_per_second":hz,
        "host_busy_seconds_per_gib":busy as f64/hz as f64*1024.0/mib,
        "interrupted_syscalls":m.retries
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn host_excludes_idle_wait_steal_and_guest() {
        assert_eq!(busy_ticks("cpu 1 2 3 40 50 6 7 80 90 100").unwrap(), 19);
        assert!(busy_ticks("cpu 1").is_err());
    }
}
