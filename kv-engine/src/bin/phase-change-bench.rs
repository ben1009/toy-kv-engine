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
    const WAL_SEGMENT_BYTES: u64 = 1 << 30;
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

        fn validate_wal_capacity(self, qualification: bool) -> Result<()> {
            const FRAME_BYTES: u64 = 4096;
            const FRAME_PAYLOAD_BYTES: u64 = 4008;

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
                required <= WAL_SEGMENT_BYTES,
                "burst requires a {required}-byte WAL budget without rotation, above the 1 GiB segment limit; reduce writers or calls per writer"
            );
            Ok(())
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

    #[cfg(feature = "bench")]
    #[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
    enum ActivationArm {
        Worker,
        Cold,
        Warm,
    }

    #[cfg(feature = "bench")]
    impl ActivationArm {
        fn as_str(self) -> &'static str {
            match self {
                Self::Worker => "worker",
                Self::Cold => "cold",
                Self::Warm => "warm",
            }
        }

        fn backend(self) -> V8DataBackend {
            match self {
                Self::Worker => V8DataBackend::Worker,
                Self::Cold | Self::Warm => V8DataBackend::Adaptive,
            }
        }
    }

    #[cfg(feature = "bench")]
    const COOLDOWN_POINT_SPANS: [usize; 3] = [32, 200, 1_000];

    #[cfg(feature = "bench")]
    const COOLDOWN_BURSTS: usize = 12;

    #[cfg(feature = "bench")]
    #[derive(Clone, Copy, ValueEnum)]
    enum MixedQualification {
        Recovery,
        Frequent,
    }

    #[cfg(feature = "bench")]
    impl MixedQualification {
        fn point_spans(self) -> &'static [usize] {
            match self {
                Self::Recovery => &COOLDOWN_POINT_SPANS,
                Self::Frequent => &[64, 128],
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
        /// Compare pre-verified Worker, Cold Adaptive, and Warm Adaptive starts.
        #[cfg(feature = "bench")]
        #[arg(long, value_enum, requires = "qualification_format")]
        activation_arm: Option<ActivationArm>,
        /// Capture activation timings for an independent diagnostic run.
        #[cfg(feature = "bench")]
        #[arg(long, requires = "activation_arm")]
        activation_diagnostics: bool,
        /// Run 12 short Batch64 bursts interleaved with Point1 recovery phases.
        #[cfg(feature = "bench")]
        #[arg(long, conflicts_with_all = ["qualification_format", "alignment"])]
        cooldown_mixed: bool,
        /// Score repeated Point1 and Batch64 writes with WAL diagnostics disabled.
        #[cfg(feature = "bench")]
        #[arg(long, value_enum, conflicts_with_all = ["alignment", "cooldown_mixed", "activation_arm"])]
        mixed_qualification: Option<MixedQualification>,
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
                        max_segment_bytes: WAL_SEGMENT_BYTES,
                        max_unarchived_bytes: 5 * WAL_SEGMENT_BYTES,
                        max_source_spool_bytes: 5 * WAL_SEGMENT_BYTES,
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
        release_to_first_api_ns: Option<u128>,
        first_call_ns: Option<u128>,
        first_completion_ns: Option<u128>,
        first_four_completion_ns: Option<u128>,
        first_sixteen_completion_ns: Option<u128>,
        prefix_api_latency_ns: Vec<u128>,
    }

    struct BurstTiming {
        setup: Duration,
        wall: Duration,
        released_at: Instant,
        completed_at: Instant,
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

    struct BurstGateGuard<'a> {
        start: &'a OnceLock<Option<Instant>>,
        finish: &'a OnceLock<()>,
    }

    impl Drop for BurstGateGuard<'_> {
        fn drop(&mut self) {
            let _ = self.start.set(None);
            let _ = self.finish.set(());
        }
    }

    fn write_burst<T>(
        db: &KvEngine,
        first_key: u64,
        burst: BurstConfig,
        before_release: impl FnOnce() -> Result<T>,
    ) -> Result<(T, BurstTiming)> {
        let setup_start = Instant::now();
        let batch_size = usize::try_from(burst.batch_size())?;
        let calls = usize::try_from(burst.calls_per_writer)?;
        let start: OnceLock<Option<Instant>> = OnceLock::new();
        let finish = OnceLock::new();
        thread::scope(|scope| {
            let _gates = BurstGateGuard {
                start: &start,
                finish: &finish,
            };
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
                            release_to_first_api_ns: None,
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
                                            latency.release_to_first_api_ns =
                                                Some(began.duration_since(released_at).as_nanos());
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
                handles.push(handle.context("spawn burst writer")?);
            }
            drop(ready_tx);
            drop(done_tx);
            for _ in 0..burst.writers {
                ready_rx.recv().context("wait for prepared burst writer")?;
            }
            let setup = setup_start.elapsed();
            let preceding_phase = before_release()?;
            let before = Usage::read()?;
            let released_at = Instant::now();
            let _ = start.set(Some(released_at));
            let measurement = (|| -> Result<_> {
                let mut completed_at = released_at;
                for _ in 0..burst.writers {
                    completed_at =
                        completed_at.max(done_rx.recv().context("wait for burst completion")?);
                }
                Ok((completed_at, Usage::read()?))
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
            let (completed_at, after) = measurement?;
            Ok((
                preceding_phase,
                BurstTiming {
                    setup,
                    wall: completed_at.duration_since(released_at),
                    released_at,
                    completed_at,
                    join,
                    before,
                    after,
                    writers,
                },
            ))
        })
    }

    #[cfg(feature = "bench")]
    fn snapshot(db: &KvEngine) -> Result<Value> {
        db.adaptive_diagnostics().context(
            "active WAL has no diagnostics; set TOYKV_WAL_V8_DATA_BACKEND=adaptive and TOYKV_WAL_V8_ADAPTIVE_DIAG=1",
        )
    }

    #[cfg(feature = "bench")]
    struct DiagnosticWindow {
        phase: usize,
        first_key: u64,
        puts: usize,
        calls: usize,
    }

    #[cfg(feature = "bench")]
    struct DiagnosticStart {
        state: Value,
        profile: kv_engine::mem_table::WriteProfileSnapshot,
    }

    #[cfg(feature = "bench")]
    impl DiagnosticStart {
        fn read(db: &KvEngine) -> Result<Self> {
            Ok(Self {
                state: snapshot(db)?,
                profile: db.write_profile(),
            })
        }
    }

    #[cfg(feature = "bench")]
    fn diagnostic_sample(
        db: &KvEngine,
        window: DiagnosticWindow,
        start: DiagnosticStart,
        wall: Duration,
        usage: Usage,
        end: Usage,
    ) -> Result<Value> {
        let DiagnosticWindow {
            phase,
            first_key,
            puts,
            calls,
        } = window;
        let DiagnosticStart {
            state: before,
            profile: profile_before,
        } = start;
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

        Ok(json!({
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
        }))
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

    struct PhaseTiming {
        started_at: Instant,
        completed_at: Instant,
        puts: u64,
        before: Usage,
        after: Usage,
    }

    impl PhaseTiming {
        fn metrics(&self) -> Value {
            phase_metrics(
                self.puts,
                self.completed_at.duration_since(self.started_at),
                self.before,
                self.after,
            )
        }
    }

    fn qualified_phase(puts: u64, write: impl FnOnce() -> Result<()>) -> Result<PhaseTiming> {
        let before = Usage::read()?;
        let started_at = Instant::now();
        write()?;
        let completed_at = Instant::now();
        let after = Usage::read()?;
        Ok(PhaseTiming {
            started_at,
            completed_at,
            puts,
            before,
            after,
        })
    }

    fn phase_metrics(puts: u64, wall: Duration, before: Usage, after: Usage) -> Value {
        json!({
            "puts": puts,
            "wall_ns": wall.as_nanos(),
            "put_ops_per_sec": puts as f64 / wall.as_secs_f64(),
            "process_cpu_us_per_put": (after.cpu_us - before.cpu_us) / puts as f64,
        })
    }

    #[cfg(feature = "bench")]
    fn warm_adaptive_worker(db: &KvEngine) -> Result<u64> {
        let keys: Vec<_> = (0_u64..64).map(u64::to_be_bytes).collect();
        let batch: Vec<_> = keys
            .iter()
            .map(|key| WriteBatchRecord::Put(key.as_slice(), VALUE))
            .collect();
        db.write_batch(&batch)?;
        ensure!(
            db.benchmark_adaptive_solo_state() == Some((false, true)),
            "warm-up Batch64 did not activate the Adaptive worker"
        );
        for start in (64_u64..4160).step_by(64) {
            for key in start..start + 64 {
                db.put(&key.to_be_bytes(), VALUE)?;
            }
            if db.benchmark_adaptive_solo_state() == Some((true, true)) {
                return Ok(start + 64);
            }
        }
        anyhow::bail!("warm-up did not return to SoloIdle with an initialized worker")
    }

    fn qualify(args: Args, format: QualificationFormat, burst_config: BurstConfig) -> Result<()> {
        #[cfg(feature = "bench")]
        if let Some(arm) = args.activation_arm {
            ensure!(
                matches!(format, QualificationFormat::V8)
                    && args.expected_v8_data_backend == Some(arm.backend())
                    && matches!(burst_config.workload, Burst::Batch64)
                    && burst_config.writers == 8
                    && burst_config.calls_per_writer == 4,
                "activation arms require V8, explicit matching backend, and Batch64 with 8 writers × 4 calls"
            );
            ensure!(
                !args.activation_diagnostics || arm != ActivationArm::Worker,
                "activation diagnostics require an Adaptive arm"
            );
            ensure!(
                (std::env::var("TOYKV_WAL_V8_ADAPTIVE_DIAG").as_deref() == Ok("1"))
                    == args.activation_diagnostics,
                "set TOYKV_WAL_V8_ADAPTIVE_DIAG=1 only for an explicit activation diagnostic"
            );
        }
        let db = open(&args.path, format, args.expected_v8_data_backend)?;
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
        let first_key = {
            #[cfg(feature = "bench")]
            if args.activation_arm == Some(ActivationArm::Warm) {
                warm_adaptive_worker(&db)?
            } else {
                0
            }
            #[cfg(not(feature = "bench"))]
            0
        };
        #[cfg(feature = "bench")]
        let arm = args.activation_arm.map(ActivationArm::as_str);
        #[cfg(not(feature = "bench"))]
        let arm = Option::<&str>::None;
        let ((initial, state_at_release), timing) =
            write_burst(&db, first_key + 10_000, burst_config, || {
                let initial = qualified_phase(10_000, || put_range(first_key, 10_000))?;
                #[cfg(feature = "bench")]
                let mut state_at_release = None;
                #[cfg(not(feature = "bench"))]
                let state_at_release = Option::<(bool, bool)>::None;
                #[cfg(feature = "bench")]
                if let Some(arm) = args.activation_arm {
                    let expected = match arm {
                        ActivationArm::Worker => None,
                        ActivationArm::Cold => Some((true, false)),
                        ActivationArm::Warm => Some((true, true)),
                    };
                    state_at_release = db.benchmark_adaptive_solo_state();
                    ensure!(
                        state_at_release == expected,
                        "unexpected Adaptive state at release"
                    );
                }
                Ok((initial, state_at_release))
            })?;
        let transition = qualified_phase(200, || put_range(first_key + 10_000 + burst_puts, 200))?;
        let recovery = qualified_phase(10_000, || {
            put_range(first_key + 10_200 + burst_puts, 10_000)
        })?;
        #[cfg(feature = "bench")]
        let activation = if args.activation_diagnostics {
            Some(snapshot(&db)?)
        } else {
            None
        };
        let (wal_after, sst_after) = storage_files(&db_path)?;
        ensure!(
            wal_before == wal_after && sst_after.is_empty(),
            "WAL rotation or SST flush during qualification"
        );
        #[cfg(not(feature = "bench"))]
        let activation = Option::<Value>::None;
        db.close()?;
        let mut burst = phase_metrics(burst_puts, timing.wall, timing.before, timing.after);
        timing.add_details(&mut burst);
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
                "wal_segment_bytes": WAL_SEGMENT_BYTES,
                "point_to_burst_gap_ns": timing.released_at.duration_since(initial.completed_at).as_nanos(),
                "burst_to_point_gap_ns": transition.started_at.duration_since(timing.completed_at).as_nanos(),
                "release_to_first_api_ns": timing.writers.iter().filter_map(|writer| writer.release_to_first_api_ns).min(),
                "activation_arm": arm,
                "adaptive_state_at_release": state_at_release.map(|(solo_idle, worker_initialized)| {
                    json!({"solo_idle": solo_idle, "worker_initialized": worker_initialized})
                }),
                "warmup_puts": first_key,
                "activation_diagnostics": activation,
                "initial": initial.metrics(),
                "burst_phase": burst,
                "transition": transition.metrics(),
                "recovery": recovery.metrics(),
                "wal_files_before": wal_before.len(),
                "wal_files_after": wal_after.len(),
                "sst_files_after": sst_after.len(),
            }))?
        );
        Ok(())
    }

    #[cfg(feature = "bench")]
    fn qualify_mixed(args: Args, config: BurstConfig, workload: MixedQualification) -> Result<()> {
        let format = args.qualification_format.unwrap_or(QualificationFormat::V8);
        ensure!(
            matches!(config.workload, Burst::Batch64)
                && config.writers == 8
                && config.calls_per_writer == 4
                && match format {
                    QualificationFormat::V7 => args.expected_v8_data_backend.is_none(),
                    QualificationFormat::V8 => matches!(
                        args.expected_v8_data_backend,
                        Some(V8DataBackend::Adaptive | V8DataBackend::Worker)
                    ),
                },
            "mixed qualification requires Batch64 with eight writers, four calls, and an explicit V8 backend for V8"
        );
        ensure!(
            std::env::var_os("TOYKV_WAL_V8_ADAPTIVE_DIAG").is_none(),
            "unset TOYKV_WAL_V8_ADAPTIVE_DIAG for mixed qualification"
        );
        let cooldown_ms = if args.expected_v8_data_backend == Some(V8DataBackend::Adaptive) {
            Some(
                std::env::var("TOYKV_BENCH_V8_DEMOTION_COOLDOWN_MS")
                    .context("set the benchmark demotion cooldown explicitly")?
                    .parse::<u64>()?,
            )
        } else {
            None
        };
        let db = open(&args.path, format, args.expected_v8_data_backend)?;
        let db_path = args.path.join("db");
        let (wal_before, sst_before) = storage_files(&db_path)?;
        ensure!(
            !wal_before.is_empty() && sst_before.is_empty(),
            "unexpected initial storage state"
        );

        let point = |first_key: u64, puts: u64, sample: bool| -> Result<_> {
            let first_200 = sample && puts >= 200;
            let mut early_wall = None;
            let mut latencies = Vec::with_capacity(puts as usize);
            let timing = qualified_phase(puts, || {
                let began = first_200.then(Instant::now);
                for offset in 0..puts {
                    let key = (first_key + offset).to_be_bytes();
                    let started = Instant::now();
                    db.put(&key, VALUE)?;
                    latencies.push(started.elapsed().as_nanos());
                    if offset == 199 {
                        early_wall = began.map(|start| start.elapsed());
                    }
                }
                Ok(())
            })?;
            Ok((timing, early_wall, latencies))
        };

        let spans = workload.point_spans();
        let point_count = |phase: usize| -> u64 {
            if phase == 0 {
                5_000
            } else {
                spans[(phase - 1) % spans.len()] as u64
            }
        };
        let burst_puts = config.puts()?;
        let mut points = Vec::with_capacity(COOLDOWN_BURSTS + 1);
        let mut bursts = Vec::with_capacity(COOLDOWN_BURSTS);
        let mut first_key = 0;
        for phase in 0..COOLDOWN_BURSTS {
            let puts = point_count(phase);
            let (point_timing, burst) = write_burst(&db, first_key + puts, config, || {
                point(first_key, puts, phase != 0)
            })?;
            points.push(point_timing);
            bursts.push(burst);
            first_key += puts + burst_puts;
        }
        let last_puts = point_count(COOLDOWN_BURSTS);
        points.push(point(first_key, last_puts, true)?);
        let initial = &points[0].0;
        let final_point = &points[COOLDOWN_BURSTS].0;
        let mixed_puts = first_key + last_puts - initial.puts;
        let mixed = phase_metrics(
            mixed_puts,
            final_point
                .completed_at
                .duration_since(initial.completed_at),
            initial.after,
            final_point.after,
        );
        let (wal_after, sst_after) = storage_files(&db_path)?;
        ensure!(
            wal_before == wal_after && sst_after.is_empty(),
            "WAL rotation or SST flush during mixed qualification"
        );
        let backend = db.active_v8_data_backend();
        db.close()?;

        let percentiles = |mut samples: Vec<u128>| {
            samples.sort_unstable();
            let value = |rank: usize| samples[(samples.len() * rank).div_ceil(1000) - 1];
            json!({"samples": samples.len(), "p50_ns": value(500), "p99_ns": value(990), "p999_ns": value(999)})
        };
        let point_latency = percentiles(
            points[1..]
                .iter()
                .flat_map(|(_, _, samples)| samples.iter().copied())
                .collect(),
        );
        let batch_latency = percentiles(
            bursts
                .iter()
                .flat_map(|burst| &burst.writers)
                .flat_map(|writer| writer.prefix_api_latency_ns.iter().copied())
                .collect(),
        );
        let phases: Vec<_> = bursts
            .iter()
            .zip(&points[1..])
            .map(|(burst, (point, early, _))| {
                json!({
                    "burst": phase_metrics(burst_puts, burst.wall, burst.before, burst.after),
                    "point": point.metrics(),
                    "first_200_wall_ns": early.map(|wall| wall.as_nanos()),
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "complete": true,
                "wal_format": match format { QualificationFormat::V7 => 7, QualificationFormat::V8 => 8 },
                "wal_io_mode": "parallel",
                "v8_data_backend": backend,
                "point_latency": point_latency,
                "batch_latency": batch_latency,
                "demotion_cooldown_ms": cooldown_ms,
                "point_spans": spans,
                "initial": initial.metrics(),
                "mixed": mixed,
                "phases": phases,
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
        #[cfg(feature = "bench")]
        if let Some(workload) = args.mixed_qualification {
            // Fixed 8 × 4 Batch64 bursts and Point spans fit the 1 GiB segment.
            return qualify_mixed(args, burst_config, workload);
        }
        burst_config.validate_wal_capacity(args.qualification_format.is_some())?;
        #[cfg(not(feature = "bench"))]
        ensure!(
            args.qualification_format.is_some(),
            "use --qualification-format or build with --features bench"
        );
        if let Some(format) = args.qualification_format {
            return qualify(args, format, burst_config);
        }
        #[cfg(feature = "bench")]
        return run_diagnostic(args, burst_config);
        #[cfg(not(feature = "bench"))]
        unreachable!("qualification format checked before opening the database")
    }

    #[cfg(feature = "bench")]
    fn run_diagnostic(args: Args, burst_config: BurstConfig) -> Result<()> {
        ensure!(
            matches!(args.window, 200 | 500),
            "window must be 200 or 500"
        );
        // This schedule fits the existing diagnostic capacity bound at 8 × 4 calls.
        let bursts = if args.cooldown_mixed {
            ensure!(
                matches!(burst_config.workload, Burst::Batch64)
                    && burst_config.writers == 8
                    && burst_config.calls_per_writer == 4
                    && args.window == 200
                    && args.expected_v8_data_backend == Some(V8DataBackend::Adaptive),
                "cooldown diagnostics require Adaptive Batch64, 8 writers × 4 calls and 200-put windows"
            );
            COOLDOWN_BURSTS
        } else {
            2
        };
        let final_phase = 2 * bursts + 1;
        let db = open(
            &args.path,
            QualificationFormat::V8,
            args.expected_v8_data_backend,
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
        for phase in (1..=final_phase).step_by(2) {
            let puts = if phase == 1 {
                5_000
            } else if args.cooldown_mixed {
                COOLDOWN_POINT_SPANS[(phase / 2 - 1) % COOLDOWN_POINT_SPANS.len()]
            } else {
                10_200
            };
            let seed = if let Some(alignment) = args.alignment
                && phase > 1
            {
                parity(&db)? != alignment.parity()
            } else {
                false
            };
            let burst_first_key = first_key + puts as u64 + u64::from(seed);
            let mut write_point_phase = || -> Result<()> {
                if let Some(alignment) = args.alignment
                    && phase > 1
                {
                    if seed {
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
                let mut phase_wall = Duration::ZERO;
                for offset in (0..puts).step_by(args.window) {
                    let count = args.window.min(puts - offset);
                    let start = DiagnosticStart::read(&db)?;
                    let before = Usage::read()?;
                    let mut put_latencies =
                        Vec::with_capacity(if args.cooldown_mixed && phase > 1 && offset == 0 {
                            count
                        } else {
                            0
                        });
                    let sample_latency = put_latencies.capacity() > 0;
                    let began = Instant::now();
                    for key in first_key..first_key + count as u64 {
                        let key = key.to_be_bytes();
                        let started = sample_latency.then(Instant::now);
                        db.put(&key, VALUE)?;
                        if let Some(started) = started {
                            put_latencies.push(started.elapsed().as_nanos());
                        }
                    }
                    let wall = began.elapsed();
                    let after = Usage::read()?;
                    let mut sample = diagnostic_sample(
                        &db,
                        DiagnosticWindow {
                            phase,
                            first_key,
                            puts: count,
                            calls: count,
                        },
                        start,
                        wall,
                        before,
                        after,
                    )?;
                    if sample_latency {
                        put_latencies.sort_unstable();
                        sample["point_put_p99_ns"] =
                            json!(put_latencies[(99 * count).div_ceil(100) - 1]);
                    }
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
                Ok(())
            };
            if phase == final_phase {
                write_point_phase()?;
                break;
            }

            let (start, timing) = write_burst(&db, burst_first_key, burst_config, || {
                write_point_phase()?;
                DiagnosticStart::read(&db)
            })?;
            let burst_puts = burst_config.puts()?;
            let mut sample = diagnostic_sample(
                &db,
                DiagnosticWindow {
                    phase: phase + 1,
                    first_key,
                    puts: usize::try_from(burst_puts)?,
                    calls: usize::try_from(burst_config.calls()?)?,
                },
                start,
                timing.wall,
                timing.before,
                timing.after,
            )?;
            timing.add_details(&mut sample);
            windows.push(sample);
            first_key += burst_puts;
        }
        let (wal_after, sst_after) = storage_files(&db_path)?;
        ensure!(
            wal_after == wal_before && sst_after.is_empty(),
            "WAL rotation or SST flush during diagnostic"
        );
        let cooldown_diagnostics = args.cooldown_mixed.then(|| snapshot(&db)).transpose()?;
        db.close()?;
        let result = json!({
            "complete": true,
            "v8_data_backend": v8_data_backend,
            "burst": format!("{:?}", args.burst),
                "burst_writers": burst_config.writers,
                "burst_calls_per_writer": burst_config.calls_per_writer,
                "burst_batch_size": burst_config.batch_size(),
                "wal_segment_bytes": WAL_SEGMENT_BYTES,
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
            "cooldown_diagnostics": cooldown_diagnostics,
        });
        println!("{}", serde_json::to_string_pretty(&result)?);
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use std::panic::catch_unwind;
        use std::sync::OnceLock;
        use std::thread;
        use std::time::Instant;

        use super::{Burst, BurstConfig, BurstGateGuard};

        #[test]
        fn panic_releases_burst_gates_before_scope_joins() {
            for released in [false, true] {
                let start = OnceLock::new();
                let finish = OnceLock::new();
                let outcome = catch_unwind(|| {
                    thread::scope(|scope| {
                        let _gates = BurstGateGuard {
                            start: &start,
                            finish: &finish,
                        };
                        scope.spawn(|| {
                            if start.wait().is_some() {
                                finish.wait();
                            }
                        });
                        if released {
                            start.set(Some(Instant::now())).unwrap();
                        }
                        panic!("injected controller panic");
                    });
                });
                assert!(outcome.is_err());
                assert_eq!(start.get().unwrap().is_some(), released);
                assert!(finish.get().is_some());
            }
        }

        #[test]
        fn qualification_batch64_matrix_fits_one_segment() {
            for writers in [8, 16] {
                for calls_per_writer in [1, 4, 16, 50, 64, 256, 512, 1024] {
                    let burst = BurstConfig {
                        workload: Burst::Batch64,
                        writers,
                        calls_per_writer,
                    };
                    assert_eq!(
                        burst.validate_wal_capacity(true).is_ok(),
                        (writers, calls_per_writer) != (16, 1024),
                        "{writers} writers × {calls_per_writer} calls"
                    );
                }
            }
        }

        #[test]
        fn diagnostic_budget_accounts_for_both_bursts() {
            let mut burst = BurstConfig {
                workload: Burst::Batch64,
                writers: 8,
                calls_per_writer: 1024,
            };
            assert!(burst.validate_wal_capacity(true).is_ok());
            assert!(burst.validate_wal_capacity(false).is_err());
            burst.calls_per_writer = 512;
            assert!(burst.validate_wal_capacity(false).is_ok());
        }
    }
}
