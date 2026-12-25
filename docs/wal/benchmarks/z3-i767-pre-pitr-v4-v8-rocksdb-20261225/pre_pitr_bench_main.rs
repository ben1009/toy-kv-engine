use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use kv_engine::compact::CompactionOptions;
use kv_engine::lsm_storage::{KvEngine, LsmStorageOptions, WriteBatchRecord};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum Mode {
    Point,
    Batch,
}

#[derive(Debug, Parser)]
struct Cli {
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long)]
    path: PathBuf,
    #[arg(long, default_value_t = 1)]
    threads: usize,
    #[arg(long, default_value_t = 1024)]
    value_size: usize,
    #[arg(long, default_value_t = 2)]
    warmup_secs: u64,
    #[arg(long, default_value_t = 10)]
    measurement_secs: u64,
    #[arg(long, default_value_t = 64)]
    batch_size: usize,
    #[arg(long, default_value_t = 768_000)]
    num: usize,
    #[arg(long, default_value_t = 10)]
    latency_sample_every: usize,
    #[arg(long, default_value_t = 8)]
    tokio_threads: usize,
    #[arg(long, default_value_t = 512 * 1024 * 1024)]
    target_sst_size: usize,
    #[arg(long, default_value_t = 8)]
    memtable_limit: usize,
}

#[derive(Clone, Copy, Default)]
struct CpuTimesMs {
    user_ms: f64,
    system_ms: f64,
}

fn process_cpu_times_ms() -> CpuTimesMs {
    let mut ru = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, ru.as_mut_ptr()) };
    if rc != 0 {
        return CpuTimesMs::default();
    }
    let ru = unsafe { ru.assume_init() };
    CpuTimesMs {
        user_ms: (ru.ru_utime.tv_sec as f64) * 1000.0 + (ru.ru_utime.tv_usec as f64) / 1000.0,
        system_ms: (ru.ru_stime.tv_sec as f64) * 1000.0 + (ru.ru_stime.tv_usec as f64) / 1000.0,
    }
}

#[derive(Serialize)]
struct LatencyRecord {
    sample_every: usize,
    samples: u64,
    unsampled_completed_operations: u64,
    avg_ms: Option<f64>,
    min_ms: Option<f64>,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    p99_ms: Option<f64>,
    p999_ms: Option<f64>,
    max_ms: Option<f64>,
}

fn percentile_latency_ms(sorted_ns: &[u64], percentile: f64) -> f64 {
    let idx = ((sorted_ns.len() - 1) as f64 * percentile).round() as usize;
    sorted_ns[idx.min(sorted_ns.len() - 1)] as f64 / 1_000_000.0
}

fn compute_latency_record(
    sample_every: usize,
    completed_operations: u64,
    mut samples_ns: Vec<u64>,
) -> LatencyRecord {
    if samples_ns.is_empty() {
        return LatencyRecord {
            sample_every,
            samples: 0,
            unsampled_completed_operations: completed_operations,
            avg_ms: None,
            min_ms: None,
            p50_ms: None,
            p95_ms: None,
            p99_ms: None,
            p999_ms: None,
            max_ms: None,
        };
    }
    samples_ns.sort_unstable();
    let sum: u128 = samples_ns.iter().map(|&v| v as u128).sum();
    let count = samples_ns.len() as u64;
    LatencyRecord {
        sample_every,
        samples: count,
        unsampled_completed_operations: completed_operations.saturating_sub(count),
        avg_ms: Some((sum as f64 / samples_ns.len() as f64) / 1_000_000.0),
        min_ms: samples_ns.first().map(|&v| v as f64 / 1_000_000.0),
        p50_ms: Some(percentile_latency_ms(&samples_ns, 0.50)),
        p95_ms: Some(percentile_latency_ms(&samples_ns, 0.95)),
        p99_ms: Some(percentile_latency_ms(&samples_ns, 0.99)),
        p999_ms: Some(percentile_latency_ms(&samples_ns, 0.999)),
        max_ms: samples_ns.last().map(|&v| v as f64 / 1_000_000.0),
    }
}

#[derive(Serialize)]
struct EffectiveOptions {
    engine: &'static str,
    driver: &'static str,
    target_sst_size: usize,
    num_memtable_limit: usize,
    compaction: &'static str,
    enable_wal: bool,
    tokio_threads: usize,
    threads: usize,
}

#[derive(Serialize)]
struct ResultPayload {
    measure_elapsed_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    drain_elapsed_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ops_total_including_drain: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ops_finished_in_drain: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timed_steady: Option<bool>,
    ops: u64,
    ops_per_sec: f64,
    process_cpu_user_ms: f64,
    process_cpu_system_ms: f64,
    effective_options: EffectiveOptions,
}

#[derive(Serialize)]
struct RecordWrapper {
    result: ResultPayload,
    latency: LatencyRecord,
}

#[derive(Serialize)]
struct MeasurementEntry {
    workload: &'static str,
    record: RecordWrapper,
}

#[derive(Default)]
struct PointTaskOut {
    ops_in_window: u64,
    ops_total: u64,
    samples_ns: Vec<u64>,
}

fn build_options(cli: &Cli) -> LsmStorageOptions {
    LsmStorageOptions {
        block_size: 4096,
        target_sst_size: cli.target_sst_size,
        compaction_options: CompactionOptions::NoCompaction,
        enable_wal: true,
        num_memtable_limit: cli.memtable_limit,
        serializable: false,
        ..LsmStorageOptions::default()
    }
}

fn run_point(cli: &Cli) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cli.tokio_threads.max(1))
        .enable_all()
        .build()
        .context("failed to build Tokio runtime")?;

    let options = build_options(cli);
    let value = vec![b'x'; cli.value_size];
    let phase = Arc::new(AtomicU8::new(0));
    let concurrency = cli.threads;
    let sample_every = cli.latency_sample_every;
    let warmup = Duration::from_secs(cli.warmup_secs);
    let measure = Duration::from_secs(cli.measurement_secs);

    let (
        engine,
        window_elapsed,
        drain_elapsed,
        ops_in_window,
        ops_total,
        all_samples,
        cpu_start,
        cpu_end,
    ) = runtime.block_on(async {
        let engine = KvEngine::open_async(&cli.path, options)
            .await
            .context("KvEngine::open_async failed")?;

        let mut tasks = tokio::task::JoinSet::new();
        for t in 0..concurrency {
            let eng = Arc::clone(&engine);
            let val = value.clone();
            let ph = Arc::clone(&phase);
            tasks.spawn(async move {
                let mut out = PointTaskOut::default();
                let mut local_seq: u64 = 0;
                while ph.load(Ordering::Acquire) < 2 {
                    let key_id = (t as u64)
                        .wrapping_mul(1_000_000_000)
                        .wrapping_add(local_seq);
                    local_seq += 1;
                    let key = format!("k_{key_id:019}");
                    let started_phase = ph.load(Ordering::Acquire);
                    if started_phase >= 2 {
                        break;
                    }
                    let op_start = (started_phase == 1 && sample_every > 0 && key_id % (sample_every as u64) == 0)
                        .then(Instant::now);
                    eng.put_async(key.as_bytes(), &val)
                        .await
                        .context("pre_pitr put_async failed")?;
                    let finished_phase = ph.load(Ordering::Acquire);
                    if started_phase == 1 {
                        out.ops_total += 1;
                        if finished_phase == 1 {
                            out.ops_in_window += 1;
                        }
                        if let Some(t0) = op_start {
                            out.samples_ns.push(t0.elapsed().as_nanos() as u64);
                        }
                    }
                }
                Ok::<_, anyhow::Error>(out)
            });
        }

        if !warmup.is_zero() {
            tokio::time::sleep(warmup).await;
        }
        let cpu_start = process_cpu_times_ms();
        let measure_start = Instant::now();
        phase.store(1, Ordering::Release);
        if !measure.is_zero() {
            tokio::time::sleep(measure).await;
        }
        phase.store(2, Ordering::Release);
        let measure_end = Instant::now();
        let window_elapsed = measure_end.duration_since(measure_start);
        let cpu_end = process_cpu_times_ms();

        let mut ops_in_window = 0u64;
        let mut ops_total = 0u64;
        let mut all_samples = Vec::new();
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(joined) = tasks.join_next().await {
                let part = joined.context("async writer task panicked")??;
                ops_in_window += part.ops_in_window;
                ops_total += part.ops_total;
                all_samples.extend(part.samples_ns);
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("timed_steady post-deadline drain timed out")??;
        let drain_elapsed = measure_end.elapsed();

        Ok::<_, anyhow::Error>((
            engine,
            window_elapsed,
            drain_elapsed,
            ops_in_window,
            ops_total,
            all_samples,
            cpu_start,
            cpu_end,
        ))
    })?;

    runtime.block_on(async {
        let _ = engine.drain_flush_async().await;
        engine.close_async().await
    })?;

    let measure_elapsed_ms = window_elapsed.as_secs_f64() * 1000.0;
    let drain_elapsed_ms = drain_elapsed.as_secs_f64() * 1000.0;
    let ops_per_sec = if window_elapsed.is_zero() {
        0.0
    } else {
        ops_in_window as f64 / window_elapsed.as_secs_f64()
    };

    let output = vec![MeasurementEntry {
        workload: "wal_async_point",
        record: RecordWrapper {
            result: ResultPayload {
                measure_elapsed_ms,
                drain_elapsed_ms: Some(drain_elapsed_ms),
                ops_total_including_drain: Some(ops_total),
                ops_finished_in_drain: Some(ops_total.saturating_sub(ops_in_window)),
                timed_steady: Some(true),
                ops: ops_in_window,
                ops_per_sec,
                process_cpu_user_ms: (cpu_end.user_ms - cpu_start.user_ms).max(0.0),
                process_cpu_system_ms: (cpu_end.system_ms - cpu_start.system_ms).max(0.0),
                effective_options: EffectiveOptions {
                    engine: "pre_pitr_2f556ccb",
                    driver: "pre_pitr_bench",
                    target_sst_size: cli.target_sst_size,
                    num_memtable_limit: cli.memtable_limit,
                    compaction: "none",
                    enable_wal: true,
                    tokio_threads: cli.tokio_threads,
                    threads: cli.threads,
                },
            },
            latency: compute_latency_record(sample_every, ops_total, all_samples),
        },
    }];
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

fn run_batch(cli: &Cli) -> Result<()> {
    let options = build_options(cli);
    let engine = KvEngine::open(&cli.path, options).context("KvEngine::open failed")?;
    let value = vec![b'x'; cli.value_size];
    let num_keys = cli.num;
    let writer_threads = cli.threads;
    let batch_size = cli.batch_size.max(1);
    let sample_every = cli.latency_sample_every;
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;

    let cpu_start = process_cpu_times_ms();
    let start = Instant::now();
    let mut handles = Vec::with_capacity(writer_threads);
    for t in 0..writer_threads {
        let eng = Arc::clone(&engine);
        let val = value.clone();
        handles.push(std::thread::spawn(move || -> Result<(u64, Vec<u64>)> {
            let thread_ops = per_thread + usize::from(t < remainder);
            let start_idx = t * per_thread + remainder.min(t);
            let mut next = 0usize;
            let mut batch_index = 0usize;
            let mut commits = 0u64;
            let mut samples_ns = Vec::new();
            while next < thread_ops {
                let current_batch = (thread_ops - next).min(batch_size);
                let mut keys = Vec::with_capacity(current_batch);
                for i in 0..current_batch {
                    keys.push(format!("key{:08}", start_idx + next + i).into_bytes());
                }
                let records: Vec<WriteBatchRecord<&[u8]>> = keys
                    .iter()
                    .map(|k| WriteBatchRecord::Put(k.as_slice(), val.as_slice()))
                    .collect();
                let op_start = (sample_every > 0 && batch_index % sample_every == 0)
                    .then(Instant::now);
                eng.write_batch(&records)
                    .context("pre_pitr write_batch failed")?;
                if let Some(t0) = op_start {
                    samples_ns.push(t0.elapsed().as_nanos() as u64);
                }
                commits += 1;
                next += current_batch;
                batch_index += 1;
            }
            Ok((commits, samples_ns))
        }));
    }

    let mut total_commits = 0u64;
    let mut all_samples = Vec::new();
    let mut first_err = None;
    for handle in handles {
        match handle
            .join()
            .map_err(|_| anyhow::anyhow!("batch writer panicked"))?
        {
            Ok((c, s)) => {
                total_commits += c;
                all_samples.extend(s);
            }
            Err(e) => {
                first_err.get_or_insert(e);
            }
        }
    }
    if let Some(err) = first_err {
        let _ = engine.close();
        return Err(err);
    }

    let elapsed = start.elapsed();
    let cpu_end = process_cpu_times_ms();

    let _ = engine.drain_flush();
    engine.close()?;

    let measure_elapsed_ms = elapsed.as_secs_f64() * 1000.0;
    let ops_per_sec = if elapsed.is_zero() {
        0.0
    } else {
        num_keys as f64 / elapsed.as_secs_f64()
    };

    let output = vec![MeasurementEntry {
        workload: "wal_batch_concurrent",
        record: RecordWrapper {
            result: ResultPayload {
                measure_elapsed_ms,
                drain_elapsed_ms: None,
                ops_total_including_drain: None,
                ops_finished_in_drain: None,
                timed_steady: None,
                ops: num_keys as u64,
                ops_per_sec,
                process_cpu_user_ms: (cpu_end.user_ms - cpu_start.user_ms).max(0.0),
                process_cpu_system_ms: (cpu_end.system_ms - cpu_start.system_ms).max(0.0),
                effective_options: EffectiveOptions {
                    engine: "pre_pitr_2f556ccb",
                    driver: "pre_pitr_bench",
                    target_sst_size: cli.target_sst_size,
                    num_memtable_limit: cli.memtable_limit,
                    compaction: "none",
                    enable_wal: true,
                    tokio_threads: cli.tokio_threads,
                    threads: cli.threads,
                },
            },
            latency: compute_latency_record(sample_every, total_commits, all_samples),
        },
    }];
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    ensure!(cli.threads >= 1, "--threads must be >= 1");
    match cli.mode {
        Mode::Point => run_point(&cli),
        Mode::Batch => run_batch(&cli),
    }
}
