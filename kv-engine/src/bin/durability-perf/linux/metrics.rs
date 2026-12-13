use super::*;

pub(super) struct Counters {
    process: f64,
    process_user: f64,
    process_sys: f64,
    busy: u64,
    sched_cpu_ns: Option<u64>,
    devices: std::collections::BTreeMap<String, (u64, Instant)>,
}

fn sched_cpu_ns(contents: &str) -> Result<Option<u64>> {
    let Some(first) = contents.lines().next() else {
        return Ok(None);
    };
    let mut parts = first.split_whitespace();
    if parts.next() != Some("version") {
        return Ok(None);
    }
    let version: u32 = parts.next().context("missing schedstat version")?.parse()?;
    if version < 15 {
        return Ok(None);
    }
    let mut total = 0u64;
    for line in contents.lines() {
        let mut fields = line.split_whitespace();
        let Some(tag) = fields.next() else {
            continue;
        };
        if tag
            .strip_prefix("cpu")
            .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
        {
            // Field 7 (0-indexed after cpuN) is rq_cpu_time in nanoseconds.
            let ns: u64 = fields
                .nth(6)
                .with_context(|| format!("missing rq_cpu_time on {tag}"))?
                .parse()?;
            total = total
                .checked_add(ns)
                .context("schedstat CPU time overflow")?;
        }
    }
    Ok(Some(total))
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

impl Counters {
    pub(super) fn read(names: &[String]) -> Result<Self> {
        let mut devices = std::collections::BTreeMap::new();
        for name in names {
            ensure!(
                !matches!(name.as_str(), "" | "." | "..")
                    && !name.contains('/')
                    && !devices.contains_key(name),
                "invalid or repeated device {name}"
            );
            let stat = std::fs::read_to_string(format!("/sys/block/{name}/stat"))
                .with_context(|| format!("read counters for {name}"))?;
            devices.insert(name.clone(), (write_ms(&stat)?, Instant::now()));
        }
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
        let mut ru = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: ru is a valid writable rusage struct for RUSAGE_SELF.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, ru.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: getrusage succeeded above.
        let ru = unsafe { ru.assume_init() };
        let timeval_secs = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 * 1e-6;
        let sched_enabled = match std::fs::read_to_string("/proc/sys/kernel/sched_schedstats") {
            Ok(v) => v.trim() != "0",
            Err(e) if e.kind() == io::ErrorKind::NotFound => true,
            Err(e) => return Err(e.into()),
        };
        let sched_cpu_ns = if sched_enabled {
            match std::fs::read_to_string("/proc/schedstat") {
                Ok(s) => sched_cpu_ns(&s)?,
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => return Err(e.into()),
            }
        } else {
            None
        };
        Ok(Self {
            busy,
            devices,
            process: ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9,
            process_user: timeval_secs(ru.ru_utime),
            process_sys: timeval_secs(ru.ru_stime),
            sched_cpu_ns,
        })
    }
}

fn write_ms(stat: &str) -> Result<u64> {
    Ok(stat
        .split_whitespace()
        .nth(7)
        .context("missing write time")?
        .parse()?)
}

fn device_depth(before: &Counters, after: &Counters) -> Result<Value> {
    if before.devices.is_empty() {
        return Ok(Value::Null);
    }
    let mut members = serde_json::Map::new();
    let mut total = 0.0;
    for (name, &(initial, start)) in &before.devices {
        let &(last, end) = after.devices.get(name).context("missing device snapshot")?;
        let ms = last
            .checked_sub(initial)
            .context("device counter regressed")?;
        let elapsed = end.duration_since(start).as_secs_f64();
        ensure!(elapsed > 0.0, "empty device sample");
        let depth = ms as f64 / (elapsed * 1000.0);
        total += depth;
        members.insert(
            name.clone(),
            json!({"write_ms":ms,"seconds":elapsed,"mean":depth}),
        );
    }
    Ok(json!({"mean":total,"members":members}))
}

#[derive(Debug)]
pub(super) struct Sample {
    pub id: usize,
    pub lane: usize,
    pub scheduled: Instant,
    pub start: Instant,
    pub write_done: Instant,
    pub end: Instant,
}

fn latency(samples: &[Sample], get: impl Fn(&Sample) -> Duration) -> Value {
    distribution(samples.iter().map(|s| get(s).as_nanos() as u64).collect())
}

fn distribution(mut ns: Vec<u64>) -> Value {
    if ns.is_empty() {
        return json!({"count":0});
    }
    ns.sort_unstable();
    let percentile = |per_mille: usize| ns[(ns.len() * per_mille).div_ceil(1000) - 1];
    json!({"count":ns.len(),"p50":percentile(500),"p99":percentile(990),"p999":percentile(999),"max":ns.last()})
}

// Reconstruct after timing so analysis never delays refill.
fn window(samples: &[Sample], qd: usize) -> Result<Value> {
    let mut ordered: Vec<_> = samples.iter().collect();
    ordered.sort_unstable_by_key(|s| s.id);
    let mut lanes = vec![None; qd];
    let mut refill = Vec::new();
    let mut waits = Vec::new();
    let mut prefix = ordered[0].end;
    for (id, s) in ordered.iter().enumerate() {
        ensure!(
            s.id == id && s.lane < qd && s.end >= s.start,
            "invalid ticket or interval"
        );
        if let Some(previous) = lanes[s.lane].replace(s.end) {
            refill.push(
                s.start
                    .checked_duration_since(previous)
                    .context("slot reused early")?
                    .as_nanos() as u64,
            );
        }
        prefix = prefix.max(s.end);
        waits.push((prefix - s.end).as_nanos() as u64);
    }

    let mut starts: Vec<_> = samples.iter().map(|s| s.start).collect();
    starts.sort_unstable();
    // Stable ties retain CQ observation order.
    let mut completed: Vec<_> = samples.iter().collect();
    completed.sort_by_key(|s| s.end);
    let elapsed = completed.last().unwrap().end - starts[0];
    ensure!(!elapsed.is_zero(), "empty measurement");
    let mut holes = std::collections::BTreeSet::new();
    let mut next = 0;
    let mut distances = Vec::new();
    let mut full = Duration::ZERO;
    for (i, s) in completed.iter().enumerate() {
        if s.id >= next {
            holes.extend(next..s.id);
            next = s.id + 1;
        } else {
            holes.remove(&s.id);
        }
        distances.push(holes.range(..s.id).count() as u64);
        // With i prior ends, full occupancy starts at the (i + QD)th issue.
        if let Some(start) = starts.get(i + qd - 1) {
            full += s.end.saturating_duration_since(*start);
        }
    }
    let ooo = distances.iter().filter(|&&d| d > 0).count();
    Ok(json!({
        "ooo_completion_count":ooo,"ooo_completion_ratio":ooo as f64/samples.len() as f64,
        "completion_distance":distribution(distances),"completion_to_refill_ns":distribution(refill),
        "fifo_hol_wait_ns":distribution(waits),"qd_full_ns":full.as_nanos() as u64,
        "qd_full_ratio":full.as_secs_f64()/elapsed.as_secs_f64()
    }))
}

pub(super) fn summarize(m: Measurement, range: Range, arm: Arm, qd: usize) -> Result<Value> {
    let s = &m.samples;
    ensure!(
        s.len() == range.groups && !s.is_empty(),
        "sample count mismatch"
    );
    let first = s.iter().map(|x| x.start).min().unwrap();
    let first_scheduled = s.iter().map(|x| x.scheduled).min().unwrap();
    let last = s.iter().map(|x| x.end).max().unwrap();
    let seconds = last.duration_since(first).as_secs_f64();
    ensure!(seconds > 0.0, "no elapsed time");
    let scheduled_seconds = last.duration_since(first_scheduled).as_secs_f64();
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
    let process_cpu_seconds_per_gib = (m.after.process - m.before.process) * 1024.0 / mib;
    let host_busy_seconds_per_gib = busy as f64 / hz as f64 * 1024.0 / mib;
    let (host_sched_cpu_seconds_per_gib, host_sched_cpu_status) =
        match (m.before.sched_cpu_ns, m.after.sched_cpu_ns) {
            (Some(before), Some(after)) => {
                let delta = after
                    .checked_sub(before)
                    .context("schedstat CPU counter regressed")?;
                if delta == 0 && process_cpu_seconds_per_gib > 0.0 {
                    (None, "unavailable")
                } else {
                    let sched_s = (delta as f64 * 1e-9) * 1024.0 / mib;
                    let status = if sched_s < process_cpu_seconds_per_gib {
                        "below_process"
                    } else {
                        "ok"
                    };
                    (Some(sched_s), status)
                }
            }
            _ => (None, "unavailable"),
        };
    Ok(json!({
        "groups":s.len(),"elapsed_seconds":seconds,"durable_mib_per_sec":mib/seconds,"groups_per_sec":s.len() as f64/seconds,
        "scheduled_elapsed_seconds":scheduled_seconds,
        "scheduled_durable_mib_per_sec":(scheduled_seconds>0.0).then_some(mib/scheduled_seconds),
        "window":window(s,qd)?,"device_write_qd_estimate":device_depth(&m.before,&m.after)?,
        "mean_group_depth":depth,"peak_submitted_unreaped_sqes":m.peak_submitted,
        "submit_syscalls":m.submit_syscalls,"wait_syscalls":m.wait_syscalls,"submitted_sqes":m.submitted_sqes,
        "pacer_spin_ns":m.pacer.spin_ns,"pacer_sleep_ns":m.pacer.sleep_ns,"pacer_timeout_count":m.pacer.timeout_count,
        "queue_ns":latency(s,|x|x.start.saturating_duration_since(x.scheduled)),
        "durable_ns":latency(s,|x|x.end-x.start),
        "end_to_end_ns":latency(s,|x|x.end.saturating_duration_since(x.scheduled)),
        "write_ns":latency(s,|x|x.write_done-x.start),
        "sync_ns":(arm!=Arm::C).then(||latency(s,|x|x.end-x.write_done)),
        "process_cpu_seconds_per_gib":process_cpu_seconds_per_gib,
        "process_user_seconds_per_gib":(m.after.process_user-m.before.process_user)*1024.0/mib,
        "process_sys_seconds_per_gib":(m.after.process_sys-m.before.process_sys)*1024.0/mib,
        "host_busy_ticks":busy,"ticks_per_second":hz,
        "host_busy_seconds_per_gib":host_busy_seconds_per_gib,
        "host_sched_cpu_seconds_per_gib":host_sched_cpu_seconds_per_gib,
        "host_sched_cpu_status":host_sched_cpu_status,
        "host_stat_below_process":host_busy_seconds_per_gib<process_cpu_seconds_per_gib,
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

    #[test]
    fn stalled_head_does_not_reduce_refill_count() -> Result<()> {
        let base = Instant::now();
        let sample = |id, lane, start, end| {
            let end = base + Duration::from_nanos(end);
            let start = base + Duration::from_nanos(start);
            Sample {
                id,
                lane,
                scheduled: start,
                start,
                write_done: end,
                end,
            }
        };
        let samples = [sample(1, 1, 1, 4), sample(2, 1, 5, 7), sample(0, 0, 0, 10)];
        let w = window(&samples, 2)?;
        assert_eq!(w["ooo_completion_count"], 2);
        assert_eq!(w["completion_distance"]["max"], 1);
        assert_eq!(w["fifo_hol_wait_ns"]["max"], 6);
        assert_eq!(w["completion_to_refill_ns"]["count"], 1);
        assert_eq!(w["completion_to_refill_ns"]["max"], 1);
        assert_eq!(w["qd_full_ns"], 5);
        assert_eq!(w["qd_full_ratio"], 0.5);
        let one = window(&samples[2..], 1)?;
        assert_eq!(one["ooo_completion_count"], 0);
        assert_eq!(one["completion_to_refill_ns"]["count"], 0);
        assert_eq!(one["qd_full_ratio"], 1.0);
        assert!(window(&[sample(0, 0, 0, 5), sample(1, 0, 4, 7)], 2).is_err());
        Ok(())
    }

    #[test]
    fn block_write_time_uses_field_eight() {
        assert_eq!(write_ms("1 2 3 4 5 6 7 80 9 10 11").unwrap(), 80);
        assert!(write_ms("1 2 3").is_err());
    }

    #[test]
    fn schedstat_sums_per_cpu_ns() {
        let sample = "\
version 17
timestamp 5948238792
cpu0 0 0 0 0 0 0 1000 200 3
domain0 SMT 00000003 0 0 0 0 0 0 0
cpu1 0 0 0 0 0 0 2500 400 5
";
        assert_eq!(sched_cpu_ns(sample).unwrap(), Some(3500));
        assert_eq!(sched_cpu_ns("version 14\ncpu0 1\n").unwrap(), None);
        assert_eq!(sched_cpu_ns("").unwrap(), None);
    }
}
