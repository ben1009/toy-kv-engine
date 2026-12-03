#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("phase-change-bench requires Linux");
    std::process::exit(1);
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    linux::run()
}

#[cfg(target_os = "linux")]
mod linux {
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, OnceLock, mpsc};
    use std::time::{Duration, Instant};
    use std::{fs, thread};

    use anyhow::{Context, Result, ensure};
    use clap::{Parser, ValueEnum};
    use kv_engine::compact::CompactionOptions;
    use kv_engine::lsm_storage::{KvEngine, LsmStorageOptions, WriteBatchRecord};
    use kv_engine::wal::WalIoMode;
    use kv_engine::{
        BackupOptions, CreateBackupOutcome, EnablePitrOutcome, PersistedPitrConfig, PitrOptions,
        PitrResumeOutcome, PitrRuntimeOptions, PitrStatusOptions, PitrWalIoMode, PitrWriterFormat,
    };
    use serde_json::{Value, json};

    const VALUE: &[u8] = &[0x5a; 1024];
    const QUALIFICATION_POINT_PUTS: u64 = 20_200;
    const DIAGNOSTIC_POINT_PUTS: u64 = 25_400;

    #[derive(Clone, Copy, Debug, ValueEnum)]
    enum Burst {
        Point8,
        Batch64,
    }

    #[derive(Clone, Copy)]
    struct BurstConfig {
        workload: Burst,
        writers: usize,
        calls_per_writer: u64,
    }

    impl BurstConfig {
        fn calls(self) -> Result<u64> {
            u64::try_from(self.writers)?
                .checked_mul(self.calls_per_writer)
                .context("burst call count overflow")
        }

        fn batch_size(self) -> u64 {
            match self.workload {
                Burst::Point8 => 1,
                Burst::Batch64 => 64,
            }
        }

        fn puts(self) -> Result<u64> {
            self.calls()?
                .checked_mul(self.batch_size())
                .context("burst put count overflow")
        }

        fn wal_segment_bytes(self, qualification: bool) -> Result<u64> {
            const FRAME_BYTES: u64 = 4096;
            const FRAME_PAYLOAD_BYTES: u64 = 4008;
            const SEGMENT_LIMIT: u64 = 1 << 30;

            // As in write-perf, bound each commit by its DATA frames and one
            // uncoalesced FRONTIER. Include both bursts and alignment writes
            // in diagnostics, plus space for headers and extent preparation.
            let frame_count = |writes: u64| {
                (((VALUE.len() as u64 + 128) * writes).div_ceil(FRAME_PAYLOAD_BYTES)) + 1
            };
            let (repetitions, point_puts) = if qualification {
                (1, QUALIFICATION_POINT_PUTS)
            } else {
                (2, DIAGNOSTIC_POINT_PUTS)
            };
            let required = self
                .calls()?
                .checked_mul(repetitions * frame_count(self.batch_size()))
                .and_then(|frames| frames.checked_add(point_puts * frame_count(1)))
                .and_then(|frames| frames.checked_mul(FRAME_BYTES))
                .and_then(|bytes| bytes.checked_add(1 << 20))
                .context("phase-change WAL size overflow")?;
            ensure!(
                required <= SEGMENT_LIMIT,
                "burst requires a {required}-byte WAL budget without rotation, above the 1 GiB segment limit; reduce writers or calls per writer"
            );
            Ok(required.max(256 << 20))
        }
    }

    #[derive(Clone, Copy, Debug, ValueEnum)]
    enum Alignment {
        DataFirst,
        FrontierFirst,
    }

    #[cfg(feature = "bench")]
    impl Alignment {
        fn parity(self) -> u64 {
            match self {
                Self::DataFirst => 0,
                Self::FrontierFirst => 1,
            }
        }
    }

    #[derive(Clone, Copy, Debug, ValueEnum)]
    enum QualificationFormat {
        V7,
        V8,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
    enum V8DataBackend {
        Worker,
        #[value(name = "solo_direct", alias = "solo-direct")]
        SoloDirect,
        Adaptive,
    }

    impl V8DataBackend {
        const fn as_str(self) -> &'static str {
            match self {
                Self::Worker => "worker",
                Self::SoloDirect => "solo_direct",
                Self::Adaptive => "adaptive",
            }
        }
    }

    #[derive(Parser)]
    struct Args {
        /// New directory for this run's database and backup repository.
        path: PathBuf,
        #[arg(value_enum)]
        burst: Burst,
        #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..))]
        burst_writers: u32,
        /// Calls per writer. Defaults to 3000 for Point8 and 50 for Batch64.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        burst_calls_per_writer: Option<u64>,
        #[arg(long, default_value_t = 200)]
        window: usize,
        #[arg(long, value_enum)]
        alignment: Option<Alignment>,
        /// Run the formal three-phase workload without Adaptive diagnostics.
        #[arg(long, value_enum, conflicts_with = "alignment")]
        qualification_format: Option<QualificationFormat>,
        /// Fail fast if the active V8 DATA backend does not match this expectation.
        #[arg(long, value_enum)]
        expected_v8_data_backend: Option<V8DataBackend>,
    }

    #[derive(Clone, Copy)]
    struct Usage {
        cpu_us: f64,
        #[cfg(feature = "bench")]
        voluntary: libc::c_long,
        #[cfg(feature = "bench")]
        involuntary: libc::c_long,
    }

    impl Usage {
        fn read() -> Result<Self> {
            let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
            // SAFETY: getrusage writes the output structure on success.
            if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
                return Err(std::io::Error::last_os_error()).context("getrusage");
            }
            // SAFETY: getrusage succeeded.
            let usage = unsafe { usage.assume_init() };
            let micros = |t: libc::timeval| t.tv_sec as f64 * 1_000_000.0 + t.tv_usec as f64;
            Ok(Self {
                cpu_us: micros(usage.ru_utime) + micros(usage.ru_stime),
                #[cfg(feature = "bench")]
                voluntary: usage.ru_nvcsw,
                #[cfg(feature = "bench")]
                involuntary: usage.ru_nivcsw,
            })
        }
    }

    fn open(
        path: &Path,
        format: QualificationFormat,
        expected_backend: Option<V8DataBackend>,
        segment_bytes: u64,
    ) -> Result<Arc<KvEngine>> {
        fs::create_dir(path).with_context(|| format!("create {}", path.display()))?;
        let options = LsmStorageOptions {
            compaction_options: CompactionOptions::NoCompaction,
            target_sst_size: 1 << 30,
            enable_wal: true,
            pitr_writer_format: match format {
                QualificationFormat::V7 => PitrWriterFormat::V7,
                QualificationFormat::V8 => PitrWriterFormat::V8,
            },
            ..LsmStorageOptions::default_for_test()
        };
        let db = KvEngine::open_with_wal_io_mode(path.join("db"), options, WalIoMode::Parallel)?;
        let repository = path.join("repository");
        ensure!(
            matches!(
                db.create_backup(BackupOptions {
                    repository: repository.clone(),
                    use_hard_links: false,
                })?,
                CreateBackupOutcome::Committed(_)
            ),
            "PITR base backup failed"
        );
        ensure!(
            matches!(
                db.enable_pitr(PitrOptions {
                    repository: repository.clone(),
                    config: PersistedPitrConfig {
                        archive_interval: Duration::from_secs(3600),
                        max_segment_bytes: segment_bytes,
                        max_unarchived_bytes: 5 * segment_bytes,
                        max_source_spool_bytes: 5 * segment_bytes,
                    },
                    runtime: PitrRuntimeOptions::default(),
                })?,
                EnablePitrOutcome::Enabled { .. }
            ),
            "PITR enable did not complete"
        );
        let expected = match format {
            QualificationFormat::V7 => {
                db.put(b"phase-change-v7-migration-seed", b"setup")?;
                ensure!(
                    matches!(db.resume_pitr(&repository)?, PitrResumeOutcome::Resumed),
                    "PITR V7 migration failed"
                );
                7
            }
            QualificationFormat::V8 => {
                db.wait_for_pitr_benchmark_maintenance()?;
                8
            }
        };
        let status = db.pitr_status(PitrStatusOptions {
            cursor: None,
            page_size: kv_engine::MAX_STATUS_PAGE_SIZE,
        })?;
        ensure!(
            status.active_wal_format_version == Some(expected)
                && status.active_wal_io_mode == Some(PitrWalIoMode::Parallel),
            "expected active V{expected} Parallel PITR WAL"
        );
        let actual_backend = db.active_v8_data_backend();
        match format {
            QualificationFormat::V7 => {
                ensure!(
                    expected_backend.is_none(),
                    "--expected-v8-data-backend cannot be used with V7"
                );
                ensure!(
                    actual_backend.is_none(),
                    "expected no active V8 DATA backend for V7, got {actual_backend:?}"
                );
            }
            QualificationFormat::V8 => {
                ensure!(
                    actual_backend.is_some(),
                    "active V8 Parallel WAL did not report a DATA backend"
                );
                let env_backend = std::env::var("TOYKV_WAL_V8_DATA_BACKEND")
                    .ok()
                    .map(|value| match value.trim().to_ascii_lowercase().as_str() {
                        "solo-direct" => "solo_direct".to_string(),
                        other => other.to_string(),
                    });
                let expected_backend = expected_backend
                    .map(|backend| backend.as_str().to_string())
                    .or(env_backend);
                if let Some(expected_backend) = expected_backend {
                    ensure!(
                        actual_backend == Some(expected_backend.as_str()),
                        "expected V8 DATA backend {expected_backend}, got {actual_backend:?}"
                    );
                }
            }
        }
        Ok(db)
    }

    #[derive(serde::Serialize)]
    struct WriterLatency {
        writer: usize,
        first_call_ns: Option<u128>,
        first_completion_ns: Option<u128>,
        first_four_completion_ns: Option<u128>,
        first_sixteen_completion_ns: Option<u128>,
        prefix_api_latency_ns: Vec<u128>,
    }

    struct BurstTiming {
        setup: Duration,
        wall: Duration,
        join: Duration,
        before: Usage,
        after: Usage,
        writers: Vec<WriterLatency>,
    }

    impl BurstTiming {
        fn add_details(&self, sample: &mut Value) {
            sample["setup_wall_ns"] = json!(self.setup.as_nanos());
            sample["join_wall_ns"] = json!(self.join.as_nanos());
            sample["writer_latency"] = json!(self.writers);
        }
    }

    fn write_burst(db: &KvEngine, first_key: u64, burst: BurstConfig) -> Result<BurstTiming> {
        let setup_start = Instant::now();
        let batch_size = usize::try_from(burst.batch_size())?;
        let calls = usize::try_from(burst.calls_per_writer)?;
        let start: OnceLock<Option<Instant>> = OnceLock::new();
        let finish = OnceLock::new();
        thread::scope(|scope| {
            let (ready_tx, ready_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            let mut handles = Vec::with_capacity(burst.writers);
            for writer in 0..burst.writers {
                let (ready_tx, done_tx) = (ready_tx.clone(), done_tx.clone());
                let (start, finish) = (&start, &finish);
                let handle = thread::Builder::new().spawn_scoped(
                    scope,
                    move || -> Result<Option<WriterLatency>> {
                        let writer_start = first_key + (writer * calls * batch_size) as u64;
                        let keys: Vec<_> = (writer_start
                            ..writer_start + (calls * batch_size) as u64)
                            .map(u64::to_be_bytes)
                            .collect();
                        let batch: Vec<_> = if matches!(burst.workload, Burst::Batch64) {
                            keys.iter()
                                .map(|key| WriteBatchRecord::Put(key.as_slice(), VALUE))
                                .collect()
                        } else {
                            Vec::new()
                        };
                        let mut latency = WriterLatency {
                            writer,
                            first_call_ns: None,
                            first_completion_ns: None,
                            first_four_completion_ns: None,
                            first_sixteen_completion_ns: None,
                            prefix_api_latency_ns: Vec::with_capacity(calls.min(16)),
                        };
                        ready_tx.send(()).context("report ready burst writer")?;
                        drop(ready_tx);

                        // The main thread releases this start barrier only after
                        // every writer has prepared its requests.
                        let Some(released_at) = *start.wait() else {
                            return Ok(None);
                        };
                        let outcome = (|| -> Result<()> {
                            for (call, call_keys) in keys.chunks_exact(batch_size).enumerate() {
                                let began = (call < 16).then(Instant::now);
                                match burst.workload {
                                    Burst::Point8 => db.put(&call_keys[0], VALUE)?,
                                    Burst::Batch64 => {
                                        let offset = call * batch_size;
                                        db.write_batch(&batch[offset..offset + batch_size])?;
                                    }
                                }
                                if let Some(began) = began {
                                    let completed_at = Instant::now();
                                    let api = completed_at.duration_since(began).as_nanos();
                                    latency.prefix_api_latency_ns.push(api);
                                    let since_release =
                                        completed_at.duration_since(released_at).as_nanos();
                                    match call {
                                        0 => {
                                            latency.first_call_ns = Some(api);
                                            latency.first_completion_ns = Some(since_release);
                                        }
                                        3 => latency.first_four_completion_ns = Some(since_release),
                                        15 => {
                                            latency.first_sixteen_completion_ns =
                                                Some(since_release)
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            Ok(())
                        })();
                        let _ = done_tx.send(Instant::now());
                        drop(done_tx);
                        // Keep request destruction and thread teardown outside
                        // the process CPU measurement as well as the burst wall clock.
                        finish.wait();
                        outcome?;
                        Ok(Some(latency))
                    },
                );
                match handle {
                    Ok(handle) => handles.push(handle),
                    Err(error) => {
                        let _ = start.set(None);
                        return Err(error).context("spawn burst writer");
                    }
                }
            }
            drop(ready_tx);
            drop(done_tx);
            let before = (|| -> Result<Usage> {
                for _ in 0..burst.writers {
                    ready_rx.recv().context("wait for prepared burst writer")?;
                }
                Usage::read()
            })();
            let before = match before {
                Ok(before) => before,
                Err(error) => {
                    let _ = start.set(None);
                    return Err(error);
                }
            };
            let released_at = Instant::now();
            let _ = start.set(Some(released_at));
            let measurement = (|| -> Result<_> {
                let mut completed_at = released_at;
                for _ in 0..burst.writers {
                    completed_at =
                        completed_at.max(done_rx.recv().context("wait for burst completion")?);
                }
                Ok((completed_at.duration_since(released_at), Usage::read()?))
            })();
            let join_start = Instant::now();
            let _ = finish.set(());
            let writers = handles
                .into_iter()
                .enumerate()
                .map(|(writer, handle)| {
                    handle
                        .join()
                        .map_err(|_| anyhow::anyhow!("burst writer {writer} panicked"))?
                        .with_context(|| format!("burst writer {writer}"))
                        .and_then(|latency| latency.context("burst writer never started"))
                })
                .collect::<Vec<_>>()
                .into_iter()
                .collect::<Result<Vec<_>>>()?;
            let join = join_start.elapsed();
            let (wall, after) = measurement?;
            Ok(BurstTiming {
                setup: released_at.duration_since(setup_start),
                wall,
                join,
                before,
                after,
                writers,
            })
        })
    }

    #[cfg(feature = "bench")]
    fn snapshot(db: &KvEngine) -> Result<Value> {
        db.adaptive_diagnostics().context(
            "active WAL has no diagnostics; set TOYKV_WAL_V8_DATA_BACKEND=adaptive and TOYKV_WAL_V8_ADAPTIVE_DIAG=1",
        )
    }

    #[cfg(feature = "bench")]
    fn measured(
        db: &KvEngine,
        phase: usize,
        first_key: u64,
        puts: usize,
        calls: usize,
        write: impl FnOnce() -> Result<Option<BurstTiming>>,
    ) -> Result<(Duration, Value)> {
        let before = snapshot(db)?;
        let profile_before = db.write_profile();
        let usage = Usage::read()?;
        let start = Instant::now();
        let burst_timing = write().with_context(|| {
            format!("phase {phase}, first key {first_key}, WAL state before window: {before}")
        })?;
        let wall = start.elapsed();
        let end = Usage::read()?;
        let (wall, usage, end) = burst_timing.as_ref().map_or((wall, usage, end), |timing| {
            (timing.wall, timing.before, timing.after)
        });
        let after = snapshot(db)?;
        let profile_after = db.write_profile();
        let count = |state: &Value, field| state[field].as_u64().expect("diagnostic counter");
        let solo = count(&after, "solo_writes").checked_sub(count(&before, "solo_writes"));
        let parallel =
            count(&after, "parallel_writes").checked_sub(count(&before, "parallel_writes"));
        ensure!(
            matches!((solo, parallel), (Some(s), Some(p)) if s + p == calls as u64),
            "WAL path counts disagree with completed calls in phase {phase} at key {first_key}: {before} -> {after}"
        );

        let mut sample = json!({
                "phase": phase,
                "first_key": first_key,
                "puts": puts,
                "wall_ns": wall.as_nanos(),
                "put_ops_per_sec": puts as f64 / wall.as_secs_f64(),
                "process_cpu_us_per_put": (end.cpu_us - usage.cpu_us) / puts as f64,
                "voluntary_context_switches": end.voluntary - usage.voluntary,
                "involuntary_context_switches": end.involuntary - usage.involuntary,
                "solo_writes": solo,
                "parallel_writes": parallel,
                "fdatasync_ns": profile_after.wal_fdatasync_ns - profile_before.wal_fdatasync_ns,
                "sync_count": profile_after.wal_sync_count - profile_before.wal_sync_count,
                "before": before,
                "after": after,
        });
        if let Some(timing) = burst_timing {
            timing.add_details(&mut sample);
        }
        Ok((wall, sample))
    }

    fn storage_files(path: &Path) -> Result<(Vec<PathBuf>, Vec<PathBuf>)> {
        let mut wal = Vec::new();
        let mut sst = Vec::new();
        for entry in fs::read_dir(path)? {
            let path = entry?.path();
            match path.extension().and_then(|ext| ext.to_str()) {
                Some("wal") => wal.push(path),
                Some("sst") => sst.push(path),
                _ => {}
            }
        }
        wal.sort_unstable();
        sst.sort_unstable();
        Ok((wal, sst))
    }

    fn qualified_phase(puts: u64, write: impl FnOnce() -> Result<()>) -> Result<Value> {
        let before = Usage::read()?;
        let start = Instant::now();
        write()?;
        let elapsed = start.elapsed();
        let after = Usage::read()?;
        Ok(phase_metrics(puts, elapsed, before, after))
    }

    fn phase_metrics(puts: u64, wall: Duration, before: Usage, after: Usage) -> Value {
        json!({
            "puts": puts,
            "wall_ns": wall.as_nanos(),
            "put_ops_per_sec": puts as f64 / wall.as_secs_f64(),
            "process_cpu_us_per_put": (after.cpu_us - before.cpu_us) / puts as f64,
        })
    }

    fn qualify(
        args: Args,
        format: QualificationFormat,
        burst_config: BurstConfig,
        segment_bytes: u64,
    ) -> Result<()> {
        let db = open(
            &args.path,
            format,
            args.expected_v8_data_backend,
            segment_bytes,
        )?;
        let v8_data_backend = db.active_v8_data_backend();
        let db_path = args.path.join("db");
        let (wal_before, sst_before) = storage_files(&db_path)?;
        ensure!(
            !wal_before.is_empty() && sst_before.is_empty(),
            "unexpected initial storage state"
        );
        let put_range = |start: u64, count| {
            for key in start..start + count {
                db.put(&key.to_be_bytes(), VALUE)?;
            }
            Ok(())
        };
        let burst_puts = burst_config.puts()?;
        let initial = qualified_phase(10_000, || put_range(0, 10_000))?;
        let timing = write_burst(&db, 10_000, burst_config)?;
        let mut burst = phase_metrics(burst_puts, timing.wall, timing.before, timing.after);
        timing.add_details(&mut burst);
        let transition = qualified_phase(200, || put_range(10_000 + burst_puts, 200))?;
        let recovery = qualified_phase(10_000, || put_range(10_200 + burst_puts, 10_000))?;
        let (wal_after, sst_after) = storage_files(&db_path)?;
        ensure!(
            wal_before == wal_after && sst_after.is_empty(),
            "WAL rotation or SST flush during qualification"
        );
        db.close()?;
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "complete": true,
                "wal_format": match format { QualificationFormat::V7 => 7, QualificationFormat::V8 => 8 },
                "wal_io_mode": "parallel",
                "v8_data_backend": v8_data_backend,
                "burst": format!("{:?}", args.burst),
                "burst_writers": burst_config.writers,
                "burst_calls_per_writer": burst_config.calls_per_writer,
                "burst_batch_size": burst_config.batch_size(),
                "wal_segment_bytes": segment_bytes,
                "initial": initial,
                "burst_phase": burst,
                "transition": transition,
                "recovery": recovery,
                "wal_files_before": wal_before.len(),
                "wal_files_after": wal_after.len(),
                "sst_files_after": sst_after.len(),
            }))?
        );
        Ok(())
    }

    pub(super) fn run() -> Result<()> {
        let args = Args::parse();
        let burst_config = BurstConfig {
            workload: args.burst,
            writers: usize::try_from(args.burst_writers)?,
            calls_per_writer: args.burst_calls_per_writer.unwrap_or(match args.burst {
                Burst::Point8 => 3_000,
                Burst::Batch64 => 50,
            }),
        };
        let segment_bytes = burst_config.wal_segment_bytes(args.qualification_format.is_some())?;
        #[cfg(not(feature = "bench"))]
        ensure!(
            args.qualification_format.is_some(),
            "use --qualification-format or build with --features bench"
        );
        if let Some(format) = args.qualification_format {
            return qualify(args, format, burst_config, segment_bytes);
        }
        #[cfg(feature = "bench")]
        return run_diagnostic(args, burst_config, segment_bytes);
        #[cfg(not(feature = "bench"))]
        unreachable!("qualification format checked before opening the database")
    }

    #[cfg(feature = "bench")]
    fn run_diagnostic(args: Args, burst_config: BurstConfig, segment_bytes: u64) -> Result<()> {
        ensure!(
            matches!(args.window, 200 | 500),
            "window must be 200 or 500"
        );
        let db = open(
            &args.path,
            QualificationFormat::V8,
            args.expected_v8_data_backend,
            segment_bytes,
        )?;
        let v8_data_backend = db.active_v8_data_backend();
        let io = db
            .benchmark_wal_io_diagnostics()
            .context("missing V8 WAL I/O metadata")?;
        let db_path = args.path.join("db");
        let (wal_before, sst_before) = storage_files(&db_path)?;
        ensure!(
            !wal_before.is_empty() && sst_before.is_empty(),
            "unexpected initial storage state"
        );

        let extent = io
            .sliding_extent_preparation
            .context("missing V8 extent preparation")?;
        let parity = |db: &KvEngine| -> Result<u64> {
            let offset = snapshot(db)?["next_offset"]
                .as_u64()
                .context("missing WAL cursor")?;
            let relative = offset
                .checked_sub(extent.start_offset)
                .context("WAL precedes extent origin")?;
            ensure!(
                extent.window_bytes.is_multiple_of(8192),
                "expected an even number of frames per extent"
            );
            Ok((relative / 4096) % 2)
        };
        let mut seeds = Vec::new();
        let mut windows = Vec::new();
        let mut first_key = 0_u64;
        let mut baseline = 0.0;
        for phase in 1..=5 {
            if phase % 2 == 0 {
                let puts = burst_config.puts()?;
                let (_, sample) = measured(
                    &db,
                    phase,
                    first_key,
                    usize::try_from(puts)?,
                    usize::try_from(burst_config.calls()?)?,
                    || write_burst(&db, first_key, burst_config).map(Some),
                )?;
                windows.push(sample);
                first_key += puts;
                continue;
            }

            if let Some(alignment) = args.alignment
                && phase > 1
            {
                if parity(&db)? != alignment.parity() {
                    // One two-frame DATA and its FRONTIER advance the physical cursor
                    // by three frames. Keep this alignment write outside timed windows.
                    db.put(&first_key.to_be_bytes(), &[0x5a; 4096])?;
                    seeds.push(first_key);
                    first_key += 1;
                }
                ensure!(
                    parity(&db)? == alignment.parity(),
                    "failed to establish recovery alignment"
                );
            }
            let puts = if phase == 1 { 5_000 } else { 10_200 };
            let mut phase_wall = Duration::ZERO;
            for offset in (0..puts).step_by(args.window) {
                let count = args.window.min(puts - offset);
                let (wall, mut sample) = measured(&db, phase, first_key, count, count, || {
                    for key in first_key..first_key + count as u64 {
                        db.put(&key.to_be_bytes(), VALUE)?;
                    }
                    Ok(None)
                })?;
                phase_wall += wall;
                if phase > 1 {
                    let recovery = count as f64 / wall.as_secs_f64() / baseline;
                    sample["throughput_recovery"] = json!(recovery);
                    sample["flagged"] = json!(
                        recovery < 0.9
                            || sample["process_cpu_us_per_put"]
                                .as_f64()
                                .unwrap_or_default()
                                > 30.0
                    );
                }
                windows.push(sample);
                first_key += count as u64;
            }
            if let Some(alignment) = args.alignment
                && phase > 1
            {
                ensure!(
                    parity(&db)? == alignment.parity(),
                    "recovery changed WAL frame alignment"
                );
            }
            if phase == 1 {
                baseline = puts as f64 / phase_wall.as_secs_f64();
            }
        }
        let (wal_after, sst_after) = storage_files(&db_path)?;
        ensure!(
            wal_after == wal_before && sst_after.is_empty(),
            "WAL rotation or SST flush during diagnostic"
        );
        db.close()?;
        let result = json!({
            "complete": true,
            "v8_data_backend": v8_data_backend,
            "burst": format!("{:?}", args.burst),
                "burst_writers": burst_config.writers,
                "burst_calls_per_writer": burst_config.calls_per_writer,
                "burst_batch_size": burst_config.batch_size(),
                "wal_segment_bytes": segment_bytes,
            "point_window": args.window,
            "alignment": args.alignment.map(|a| format!("{a:?}")),
            "alignment_seed_keys": seeds,
            "baseline_put_ops_per_sec": baseline,
            "wal_files_before": wal_before.len(),
            "wal_files_after": wal_after.len(),
            "sst_files_after": sst_after.len(),
            "wal_io": {
                "data_o_direct": io.data.o_direct,
                "frontier_o_direct": io.frontier.o_direct,
                "sync_o_direct": io.sync.o_direct,
                "cursor_direct_completion": io.cursor_direct_completion_enabled,
                "progress_cursor": io.progress_cursor_enabled,
                "coalesce_ready_target": io.coalesce_ready_target,
            },
            "windows": windows,
        });
        println!("{}", serde_json::to_string_pretty(&result)?);
        Ok(())
    }
}
