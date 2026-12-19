#!/usr/bin/env python3
from pathlib import Path

p = Path("kv-engine/src/bin/write-perf.rs")
src = p.read_text(encoding="utf-8")

old_block = """    let per_task = num_keys / concurrency;
    let remainder = num_keys % concurrency;
    let start = Instant::now();
    let latency_samples = runtime.block_on(async {
        let mut tasks = tokio::task::JoinSet::new();
        for t in 0..concurrency {
            let eng = Arc::clone(&engine);
            let val = value.clone();
            let count = per_task + usize::from(t < remainder);
            let base = t * per_task + t.min(remainder);
            let sample_every = cfg.latency_sample_every;
            let retry_pitr_barrier = cfg.pitr;
            tasks.spawn(async move {
                let mut samples = Vec::new();
                for i in 0..count {
                    let key_id = base + i;
                    let key = format!("k_{key_id:010}");
                    let op_start = sample_every
                        .filter(|every| key_id.is_multiple_of(*every))
                        .map(|_| Instant::now());
                    loop {
                        match eng.put_async(key.as_bytes(), &val).await {
                            Ok(()) => break,
                            Err(error)
                                if retry_pitr_barrier
                                    && is_pitr_admission_barrier_error(&error) =>
                            {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    if let Some(op_start) = op_start {
                        samples.push(op_start.elapsed().as_nanos() as u64);
                    }
                }

                Ok::<_, anyhow::Error>(samples)
            });
        }
        let mut all_samples = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            all_samples.extend(joined.context("async writer task panicked")??);
        }

        Ok::<_, anyhow::Error>(all_samples)
    })?;"""

new_block = """    let fairness_duration_ms = std::env::var("FAIRNESS_DURATION_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&ms| ms > 0);
    let fairness_blocking_writers = std::env::var("FAIRNESS_BLOCKING_WRITERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(2);
    let fairness_unbounded = std::env::var_os("FAIRNESS_UNBOUNDED").is_some();
    let per_task = num_keys / concurrency;
    let remainder = num_keys % concurrency;
    let start = Instant::now();
    let (actual_ops, latency_samples) = if let Some(duration_ms) = fairness_duration_ms {
        anyhow::ensure!(
            fairness_blocking_writers < concurrency,
            "FAIRNESS_BLOCKING_WRITERS ({fairness_blocking_writers}) must be < concurrency ({concurrency})"
        );
        let async_workers = concurrency - fairness_blocking_writers;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let next_key = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let max_keys = u64::try_from(num_keys)?;
        let outcomes = runtime.block_on(async {
            let stop_timer = Arc::clone(&stop);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(duration_ms)).await;
                stop_timer.store(true, std::sync::atomic::Ordering::Release);
            });
            let mut tasks = tokio::task::JoinSet::new();
            for t in 0..concurrency {
                let eng = Arc::clone(&engine);
                let val = value.clone();
                let stop_flag = Arc::clone(&stop);
                let key_gen = Arc::clone(&next_key);
                let sample_every = cfg.latency_sample_every;
                let retry_pitr_barrier = cfg.pitr;
                if t >= async_workers {
                    tasks.spawn_blocking(move || {
                        let mut samples = Vec::new();
                        let mut puts = 0_u64;
                        let mut max_ns = 0_u64;
                        let mut first_us = 0_u128;
                        let mut last_completion = start;
                        let mut max_gap_us = 0_u128;
                        while !stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                            let key_id = key_gen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if !fairness_unbounded && key_id >= max_keys {
                                stop_flag.store(true, std::sync::atomic::Ordering::Release);
                                break;
                            }
                            let key = format!("k_{key_id:010}");
                            let began = Instant::now();
                            with_pitr_admission_retry(retry_pitr_barrier, || {
                                eng.put(key.as_bytes(), &val)
                            })?;
                            let now = Instant::now();
                            let elapsed = began.elapsed().as_nanos() as u64;
                            if puts == 0 {
                                first_us = now.duration_since(start).as_micros();
                            } else {
                                max_gap_us = max_gap_us.max(now.duration_since(last_completion).as_micros());
                            }
                            last_completion = now;
                            puts += 1;
                            max_ns = max_ns.max(elapsed);
                            samples.push(elapsed);
                        }
                        let last_us = last_completion.duration_since(start).as_micros();
                        eprintln!("FAIRNESS_BLOCKING_WORKER {t} {puts} {first_us} {last_us} {max_ns} {max_gap_us}");
                        Ok::<_, anyhow::Error>((false, puts, max_ns, max_gap_us, samples))
                    });
                } else {
                    tasks.spawn(async move {
                        let mut samples = Vec::new();
                        let mut puts = 0_u64;
                        let mut max_ns = 0_u64;
                        while !stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                            let key_id = key_gen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if !fairness_unbounded && key_id >= max_keys {
                                stop_flag.store(true, std::sync::atomic::Ordering::Release);
                                break;
                            }
                            let key = format!("k_{key_id:010}");
                            let op_start = sample_every
                                .filter(|every| key_id.is_multiple_of(*every as u64))
                                .map(|_| Instant::now());
                            loop {
                                match eng.put_async(key.as_bytes(), &val).await {
                                    Ok(()) => break,
                                    Err(error)
                                        if retry_pitr_barrier
                                            && is_pitr_admission_barrier_error(&error) =>
                                    {
                                        tokio::time::sleep(Duration::from_millis(1)).await;
                                    }
                                    Err(error) => return Err(error),
                                }
                            }
                            puts += 1;
                            if let Some(op_start) = op_start {
                                let elapsed = op_start.elapsed().as_nanos() as u64;
                                max_ns = max_ns.max(elapsed);
                                samples.push(elapsed);
                            }
                        }
                        Ok::<_, anyhow::Error>((true, puts, max_ns, 0_u128, samples))
                    });
                }
            }
            let mut outcomes = Vec::with_capacity(concurrency);
            while let Some(joined) = tasks.join_next().await {
                outcomes.push(joined.context("fairness writer task panicked")??);
            }
            Ok::<_, anyhow::Error>(outcomes)
        })?;
        let duration_us = start.elapsed().as_micros();
        let mut async_puts = 0_u64;
        let mut async_max_ns = 0_u64;
        let mut async_samples = Vec::new();
        let mut blocking_puts = 0_u64;
        let mut blocking_max_ns = 0_u64;
        let mut blocking_max_gap_us = 0_u128;
        let mut blocking_samples = Vec::new();
        let mut all_samples = Vec::new();
        for (is_async, puts, max_ns, max_gap_us, samples) in outcomes {
            if is_async {
                async_puts += puts;
                async_max_ns = async_max_ns.max(max_ns);
                async_samples.extend(samples.iter().copied());
            } else {
                blocking_puts += puts;
                blocking_max_ns = blocking_max_ns.max(max_ns);
                blocking_max_gap_us = blocking_max_gap_us.max(max_gap_us);
                blocking_samples.extend(samples.iter().copied());
            }
            all_samples.extend(samples);
        }
        let pct = |sorted: &[u64], num: usize, den: usize| -> u64 {
            if sorted.is_empty() {
                0
            } else {
                let idx = ((sorted.len() - 1) * num) / den;
                sorted[idx]
            }
        };
        async_samples.sort_unstable();
        blocking_samples.sort_unstable();
        eprintln!(
            "FAIRNESS_CLASS async workers={} puts={} duration_us={} p50_ns={} p95_ns={} p99_ns={} p999_ns={} max_ns={}",
            async_workers,
            async_puts,
            duration_us,
            pct(&async_samples, 50, 100),
            pct(&async_samples, 95, 100),
            pct(&async_samples, 99, 100),
            pct(&async_samples, 999, 1000),
            async_max_ns,
        );
        eprintln!(
            "FAIRNESS_CLASS blocking workers={} puts={} duration_us={} p50_ns={} p95_ns={} p99_ns={} p999_ns={} max_ns={} max_gap_us={}",
            fairness_blocking_writers,
            blocking_puts,
            duration_us,
            pct(&blocking_samples, 50, 100),
            pct(&blocking_samples, 95, 100),
            pct(&blocking_samples, 99, 100),
            pct(&blocking_samples, 999, 1000),
            blocking_max_ns,
            blocking_max_gap_us,
        );
        (usize::try_from(async_puts + blocking_puts)?, all_samples)
    } else {
        let samples = runtime.block_on(async {
            let mut tasks = tokio::task::JoinSet::new();
            for t in 0..concurrency {
                let eng = Arc::clone(&engine);
                let val = value.clone();
                let count = per_task + usize::from(t < remainder);
                let base = t * per_task + t.min(remainder);
                let sample_every = cfg.latency_sample_every;
                let retry_pitr_barrier = cfg.pitr;
                tasks.spawn(async move {
                    let mut samples = Vec::new();
                    for i in 0..count {
                        let key_id = base + i;
                        let key = format!("k_{key_id:010}");
                        let op_start = sample_every
                            .filter(|every| key_id.is_multiple_of(*every))
                            .map(|_| Instant::now());
                        loop {
                            match eng.put_async(key.as_bytes(), &val).await {
                                Ok(()) => break,
                                Err(error)
                                    if retry_pitr_barrier
                                        && is_pitr_admission_barrier_error(&error) =>
                                {
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                }
                                Err(error) => return Err(error),
                            }
                        }
                        if let Some(op_start) = op_start {
                            samples.push(op_start.elapsed().as_nanos() as u64);
                        }
                    }

                    Ok::<_, anyhow::Error>(samples)
                });
            }
            let mut all_samples = Vec::new();
            while let Some(joined) = tasks.join_next().await {
                all_samples.extend(joined.context("async writer task panicked")??);
            }

            Ok::<_, anyhow::Error>(all_samples)
        })?;
        (num_keys, samples)
    };"""

assert old_block in src, "old_block not found in write-perf.rs"
src = src.replace(old_block, new_block, 1)

old_params = "            num: Some(num_keys),"
new_params = "            num: Some(actual_ops),"
assert src.count(old_params) >= 1
# Replace the occurrence in run_wal_async_point right after MeasurementParams {
anchor = '        "concurrent_async",\n        &options,\n        MeasurementParams {\n            num: Some(num_keys),'
new_anchor = '        "concurrent_async",\n        &options,\n        MeasurementParams {\n            num: Some(actual_ops),'
assert anchor in src, "MeasurementParams anchor not found"
src = src.replace(anchor, new_anchor, 1)

# Also fix ops_per_sec / measure_ops in run_wal_async_point if it uses num_keys
old_measure = "    let measure_ops = num_keys as f64;"
if old_measure in src:
    # check if it's in run_wal_async_point
    idx = src.find(new_anchor)
    tail = src[idx:idx+2500]
    if "num_keys" in tail:
        tail_fixed = tail.replace("num_keys", "actual_ops")
        src = src[:idx] + tail_fixed + src[idx+2500:]

p.write_text(src, encoding="utf-8")
print("Patched write-perf.rs successfully.")
