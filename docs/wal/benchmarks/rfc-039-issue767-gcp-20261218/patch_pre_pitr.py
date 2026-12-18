#!/usr/bin/env python3
"""Harness-only measurement patch for pre-PITR 2f556ccb write-perf.rs.

Adds sampled latency (sample_every=10, including p999_ms) to `wal_concurrent`
and `wal_batch_concurrent` without touching any engine source files.
"""
from pathlib import Path
import sys

p = Path(sys.argv[1])
src = p.read_text(encoding="utf-8")

old_struct = """struct LatencyRecord {
    sample_every: usize,
    samples: u64,
    unsampled_completed_operations: u64,
    avg_ms: Option<f64>,
    min_ms: Option<f64>,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    p99_ms: Option<f64>,
    max_ms: Option<f64>,
}"""

new_struct = """struct LatencyRecord {
    sample_every: usize,
    samples: u64,
    unsampled_completed_operations: u64,
    avg_ms: Option<f64>,
    min_ms: Option<f64>,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    p99_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    p999_ms: Option<f64>,
    max_ms: Option<f64>,
}"""

assert old_struct in src, "old_struct not found"
src = src.replace(old_struct, new_struct, 1)

old_empty = """            p95_ms: None,
            p99_ms: None,
            max_ms: None,"""
new_empty = """            p95_ms: None,
            p99_ms: None,
            p999_ms: None,
            max_ms: None,"""
assert old_empty in src, "old_empty not found"
src = src.replace(old_empty, new_empty, 1)

old_full = """        p95_ms: Some(percentile_latency_ms(&sorted, 0.95)),
        p99_ms: Some(percentile_latency_ms(&sorted, 0.99)),
        max_ms: sorted.last().map(|sample| *sample as f64 / 1_000_000.0),"""
new_full = """        p95_ms: Some(percentile_latency_ms(&sorted, 0.95)),
        p99_ms: Some(percentile_latency_ms(&sorted, 0.99)),
        p999_ms: Some(percentile_latency_ms(&sorted, 0.999)),
        max_ms: sorted.last().map(|sample| *sample as f64 / 1_000_000.0),"""
assert old_full in src, "old_full not found"
src = src.replace(old_full, new_full, 1)

old_wal_conc = """fn run_wal_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_concurrent";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(true, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let baseline = collect_counters(&engine)?;
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let start = Instant::now();
    let mut handles = vec![];
    for t in 0..writer_threads {
        let eng = engine.clone();
        let val = value.clone();
        handles.push(std::thread::spawn(move || {
            let thread_ops = per_thread + usize::from(t < remainder);
            let start_idx = t * per_thread + remainder.min(t);
            for i in 0..thread_ops {
                eng.put(format!("key{:08}", start_idx + i).as_bytes(), &val)
                    .expect("put failed");
            }
        }));
    }
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))?;
    }
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    engine.drain_flush()?;
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "concurrent",
        &options,
        MeasurementParams {
            num: Some(num_keys),
            value_size: Some(cfg.value_size),
            threads: Some(writer_threads),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(num_keys as u64),
            ops_per_sec: Some(rate(num_keys as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}"""

new_wal_conc = """fn run_wal_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_concurrent";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(true, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let sample_every = cfg.latency_sample_every;
    let baseline = collect_counters(&engine)?;
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let start = Instant::now();
    let mut handles = vec![];
    for t in 0..writer_threads {
        let eng = engine.clone();
        let val = value.clone();
        handles.push(std::thread::spawn(move || {
            let thread_ops = per_thread + usize::from(t < remainder);
            let start_idx = t * per_thread + remainder.min(t);
            let mut samples = Vec::new();
            for i in 0..thread_ops {
                let do_sample = sample_every.is_some_and(|n| n > 0 && i % n == 0);
                let t0 = do_sample.then(Instant::now);
                eng.put(format!("key{:08}", start_idx + i).as_bytes(), &val)
                    .expect("put failed");
                if let Some(t0) = t0 {
                    samples.push(t0.elapsed().as_nanos() as u64);
                }
            }
            samples
        }));
    }
    let mut all_samples = Vec::new();
    for handle in handles {
        let s = handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))?;
        all_samples.extend(s);
    }
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    engine.drain_flush()?;
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    let mut m = make_measurement(
        cfg,
        workload,
        "concurrent",
        &options,
        MeasurementParams {
            num: Some(num_keys),
            value_size: Some(cfg.value_size),
            threads: Some(writer_threads),
            seed: Some(cfg.seed),
            latency_sample_every: sample_every,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(num_keys as u64),
            ops_per_sec: Some(rate(num_keys as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    );
    if let Some(every) = sample_every {
        m.record.latency = Some(latency_record(every, num_keys as u64, &all_samples));
    }
    Ok(vec![m])
}"""

assert old_wal_conc in src, "old_wal_conc not found"
src = src.replace(old_wal_conc, new_wal_conc, 1)

old_wal_batch = """fn run_wal_batch_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_batch_concurrent";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(true, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let baseline = collect_counters(&engine)?;
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let batch_size = effective_wal_batch_size(num_keys, writer_threads, cfg.wal_batch_size);
    let start = Instant::now();
    let mut handles = vec![];
    for t in 0..writer_threads {
        let eng = engine.clone();
        let val = value.clone();
        handles.push(std::thread::spawn(move || {
            let thread_ops = per_thread + usize::from(t < remainder);
            let start_idx = t * per_thread + remainder.min(t);
            let mut next = 0usize;
            while next < thread_ops {
                let current_batch = (thread_ops - next).min(batch_size);
                let mut keys = Vec::with_capacity(current_batch);
                for i in 0..current_batch {
                    keys.push(format!("key{:08}", start_idx + next + i).into_bytes());
                }
                let batch: Vec<_> = keys
                    .iter()
                    .map(|key| WriteBatchRecord::Put(key.as_slice(), val.as_slice()))
                    .collect();
                eng.write_batch(&batch).expect("write_batch failed");
                next += current_batch;
            }
        }));
    }
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))?;
    }
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    engine.drain_flush()?;
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        format!("concurrent_batch_{batch_size}"),
        &options,
        MeasurementParams {
            num: Some(num_keys),
            value_size: Some(cfg.value_size),
            batch_size: Some(batch_size),
            threads: Some(writer_threads),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(num_keys as u64),
            ops_per_sec: Some(rate(num_keys as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}"""

new_wal_batch = """fn run_wal_batch_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_batch_concurrent";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(true, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let sample_every = cfg.latency_sample_every;
    let baseline = collect_counters(&engine)?;
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let batch_size = effective_wal_batch_size(num_keys, writer_threads, cfg.wal_batch_size);
    let start = Instant::now();
    let mut handles = vec![];
    for t in 0..writer_threads {
        let eng = engine.clone();
        let val = value.clone();
        handles.push(std::thread::spawn(move || {
            let thread_ops = per_thread + usize::from(t < remainder);
            let start_idx = t * per_thread + remainder.min(t);
            let mut samples = Vec::new();
            let mut batches = 0usize;
            let mut next = 0usize;
            while next < thread_ops {
                let current_batch = (thread_ops - next).min(batch_size);
                let mut keys = Vec::with_capacity(current_batch);
                for i in 0..current_batch {
                    keys.push(format!("key{:08}", start_idx + next + i).into_bytes());
                }
                let batch: Vec<_> = keys
                    .iter()
                    .map(|key| WriteBatchRecord::Put(key.as_slice(), val.as_slice()))
                    .collect();
                let do_sample = sample_every.is_some_and(|n| n > 0 && batches % n == 0);
                let t0 = do_sample.then(Instant::now);
                eng.write_batch(&batch).expect("write_batch failed");
                if let Some(t0) = t0 {
                    samples.push(t0.elapsed().as_nanos() as u64);
                }
                next += current_batch;
                batches += 1;
            }
            (samples, batches as u64)
        }));
    }
    let mut all_samples = Vec::new();
    let mut total_batches = 0u64;
    for handle in handles {
        let (s, b) = handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))?;
        all_samples.extend(s);
        total_batches += b;
    }
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    engine.drain_flush()?;
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    let mut m = make_measurement(
        cfg,
        workload,
        format!("concurrent_batch_{batch_size}"),
        &options,
        MeasurementParams {
            num: Some(num_keys),
            value_size: Some(cfg.value_size),
            batch_size: Some(batch_size),
            threads: Some(writer_threads),
            seed: Some(cfg.seed),
            latency_sample_every: sample_every,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(num_keys as u64),
            ops_per_sec: Some(rate(num_keys as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    );
    if let Some(every) = sample_every {
        m.record.latency = Some(latency_record(every, total_batches, &all_samples));
    }
    Ok(vec![m])
}"""

assert old_wal_batch in src, "old_wal_batch not found"
src = src.replace(old_wal_batch, new_wal_batch, 1)

p.write_text(src, encoding="utf-8")
print("Patched", p)
