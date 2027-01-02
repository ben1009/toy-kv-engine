#[cfg(feature = "bench")]
#[path = "write_perf/timeline.rs"]
mod wal_timeline;
mod wrapper;

#[cfg(feature = "bench-alloc")]
mod alloc_diagnostics {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Instant;

    const SHARD_COUNT: usize = 64;

    struct OpCounters {
        count: AtomicU64,
        bytes: AtomicU64,
        sampled_wall_count: AtomicU64,
        sampled_wall_ns: AtomicU64,
        sampled_cpu_count: AtomicU64,
        sampled_cpu_ns: AtomicU64,
    }

    impl OpCounters {
        const fn new() -> Self {
            Self {
                count: AtomicU64::new(0),
                bytes: AtomicU64::new(0),
                sampled_wall_count: AtomicU64::new(0),
                sampled_wall_ns: AtomicU64::new(0),
                sampled_cpu_count: AtomicU64::new(0),
                sampled_cpu_ns: AtomicU64::new(0),
            }
        }

        fn reset(&self) {
            self.count.store(0, Ordering::Relaxed);
            self.bytes.store(0, Ordering::Relaxed);
            self.sampled_wall_count.store(0, Ordering::Relaxed);
            self.sampled_wall_ns.store(0, Ordering::Relaxed);
            self.sampled_cpu_count.store(0, Ordering::Relaxed);
            self.sampled_cpu_ns.store(0, Ordering::Relaxed);
        }

        fn read_totals(&self) -> (u64, u64, u64, u64, u64, u64) {
            (
                self.count.load(Ordering::Relaxed),
                self.bytes.load(Ordering::Relaxed),
                self.sampled_wall_count.load(Ordering::Relaxed),
                self.sampled_wall_ns.load(Ordering::Relaxed),
                self.sampled_cpu_count.load(Ordering::Relaxed),
                self.sampled_cpu_ns.load(Ordering::Relaxed),
            )
        }
    }

    #[repr(align(64))]
    struct AllocShard {
        in_flight: AtomicUsize,
        alloc: OpCounters,
        alloc_zeroed: OpCounters,
        dealloc: OpCounters,
        realloc: OpCounters,
    }

    impl AllocShard {
        const fn new() -> Self {
            Self {
                in_flight: AtomicUsize::new(0),
                alloc: OpCounters::new(),
                alloc_zeroed: OpCounters::new(),
                dealloc: OpCounters::new(),
                realloc: OpCounters::new(),
            }
        }

        fn reset(&self) {
            self.alloc.reset();
            self.alloc_zeroed.reset();
            self.dealloc.reset();
            self.realloc.reset();
        }
    }

    struct ShardInFlightGuard<'a>(&'a AllocShard);

    impl Drop for ShardInFlightGuard<'_> {
        #[inline]
        fn drop(&mut self) {
            self.0.in_flight.fetch_sub(1, Ordering::Release);
        }
    }

    pub struct CountingSystemAlloc {
        shards: [AllocShard; SHARD_COUNT],
    }

    impl CountingSystemAlloc {
        pub const fn new() -> Self {
            Self {
                shards: [const { AllocShard::new() }; SHARD_COUNT],
            }
        }

        #[inline]
        fn shard(&self) -> &AllocShard {
            #[cfg(target_os = "linux")]
            let tid = {
                // SAFETY: `pthread_self()` returns the calling thread's opaque ID without
                // allocating.
                unsafe { libc::pthread_self() as usize }
            };
            #[cfg(not(target_os = "linux"))]
            let tid = {
                let stack_marker = 0u8;
                (&raw const stack_marker) as usize
            };
            let idx = (tid.wrapping_mul(0x9e37_79b9_7f4a_7c15usize) >> 12) & (SHARD_COUNT - 1);
            &self.shards[idx]
        }

        #[inline]
        fn run_sampled<R>(
            &self,
            bytes: usize,
            select: impl FnOnce(&AllocShard) -> &OpCounters,
            op: impl FnOnce() -> R,
        ) -> R {
            let sample_every = ALLOC_SAMPLE_EVERY.load(Ordering::Relaxed);
            if sample_every == 0 {
                return op();
            }
            let shard = self.shard();
            shard.in_flight.fetch_add(1, Ordering::SeqCst);
            let _guard = ShardInFlightGuard(shard);
            // Re-check after publishing `in_flight` so a closing `finish()` cut sees either
            // `sample_every == 0` here or waits for this `in_flight` guard to drop.
            let sample_every = ALLOC_SAMPLE_EVERY.load(Ordering::SeqCst);
            if sample_every == 0 {
                return op();
            }
            let counters = select(shard);
            let seq = counters.count.fetch_add(1, Ordering::Relaxed) + 1;
            counters.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
            if !seq.is_multiple_of(sample_every) {
                return op();
            }
            // Alternate CPU-only and Wall-only brackets so `Instant::now()` and
            // `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` do not contaminate each other.
            if (seq / sample_every).is_multiple_of(2) {
                let cpu_started = thread_cpu_time_ns();
                let out = op();
                let cpu_ns = thread_cpu_time_ns().saturating_sub(cpu_started);
                counters.sampled_cpu_count.fetch_add(1, Ordering::Relaxed);
                counters.sampled_cpu_ns.fetch_add(cpu_ns, Ordering::Relaxed);
                out
            } else {
                let wall_started = Instant::now();
                let out = op();
                let wall_ns = wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                counters.sampled_wall_count.fetch_add(1, Ordering::Relaxed);
                counters
                    .sampled_wall_ns
                    .fetch_add(wall_ns, Ordering::Relaxed);
                out
            }
        }
    }

    static ALLOC_SAMPLE_EVERY: AtomicU64 = AtomicU64::new(0);

    #[inline]
    fn thread_cpu_time_ns() -> u64 {
        #[cfg(target_os = "linux")]
        {
            let mut ts = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: `ts` is a valid, aligned `timespec` out-pointer for `clock_gettime`.
            if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) } == 0 {
                return (ts.tv_sec as u64)
                    .saturating_mul(1_000_000_000)
                    .saturating_add(ts.tv_nsec as u64);
            }
            0
        }
        #[cfg(not(target_os = "linux"))]
        {
            0
        }
    }

    // SAFETY: Every method delegates directly to `std::alloc::System` with identical layout/pointer
    // arguments and never allocates internally.
    unsafe impl GlobalAlloc for CountingSystemAlloc {
        #[inline]
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            self.run_sampled(
                layout.size(),
                |s| &s.alloc,
                || {
                    // SAFETY: Caller upholds `GlobalAlloc::alloc` contract; delegated to `System`.
                    unsafe { System.alloc(layout) }
                },
            )
        }

        #[inline]
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            self.run_sampled(
                layout.size(),
                |s| &s.alloc_zeroed,
                || {
                    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` contract; delegated to
                    // `System`.
                    unsafe { System.alloc_zeroed(layout) }
                },
            )
        }

        #[inline]
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            self.run_sampled(
                layout.size(),
                |s| &s.dealloc,
                || {
                    // SAFETY: Caller upholds `GlobalAlloc::dealloc` contract; delegated to
                    // `System`.
                    unsafe { System.dealloc(ptr, layout) }
                },
            );
        }

        #[inline]
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            self.run_sampled(
                new_size,
                |s| &s.realloc,
                || {
                    // SAFETY: Caller upholds `GlobalAlloc::realloc` contract; delegated to
                    // `System`.
                    unsafe { System.realloc(ptr, layout, new_size) }
                },
            )
        }
    }

    #[global_allocator]
    static GLOBAL_ALLOC: CountingSystemAlloc = CountingSystemAlloc::new();

    fn wait_in_flight_zero() {
        for shard in &GLOBAL_ALLOC.shards {
            while shard.in_flight.load(Ordering::SeqCst) != 0 {
                std::hint::spin_loop();
            }
        }
    }

    pub struct AllocDiagnosticsGuard {
        sample_every: u64,
    }

    impl AllocDiagnosticsGuard {
        pub fn finish(mut self) -> Option<super::AllocDiagnosticsSnapshot> {
            let sample_every = self.sample_every;
            if sample_every == 0 {
                return None;
            }
            self.sample_every = 0;
            ALLOC_SAMPLE_EVERY.store(0, Ordering::SeqCst);
            wait_in_flight_zero();

            let mut alloc = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
            let mut alloc_zeroed = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
            let mut dealloc = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
            let mut realloc = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
            let acc = |dst: &mut (u64, u64, u64, u64, u64, u64),
                       src: (u64, u64, u64, u64, u64, u64)| {
                dst.0 = dst.0.saturating_add(src.0);
                dst.1 = dst.1.saturating_add(src.1);
                dst.2 = dst.2.saturating_add(src.2);
                dst.3 = dst.3.saturating_add(src.3);
                dst.4 = dst.4.saturating_add(src.4);
                dst.5 = dst.5.saturating_add(src.5);
            };
            for shard in &GLOBAL_ALLOC.shards {
                acc(&mut alloc, shard.alloc.read_totals());
                acc(&mut alloc_zeroed, shard.alloc_zeroed.read_totals());
                acc(&mut dealloc, shard.dealloc.read_totals());
                acc(&mut realloc, shard.realloc.read_totals());
            }

            let scale = |sampled_ns: u64, count: u64, sampled_count: u64| -> Option<u64> {
                (sampled_count > 0).then(|| {
                    ((sampled_ns as u128 * count as u128) / sampled_count as u128)
                        .min(u64::MAX as u128) as u64
                })
            };

            Some(super::AllocDiagnosticsSnapshot {
                sample_every,
                thread_cpu_time_supported: cfg!(target_os = "linux"),
                alloc_count: alloc.0,
                alloc_bytes: alloc.1,
                sampled_alloc_wall_count: alloc.2,
                sampled_alloc_cpu_count: alloc.4,
                estimated_alloc_wall_ns: scale(alloc.3, alloc.0, alloc.2),
                estimated_alloc_cpu_ns: scale(alloc.5, alloc.0, alloc.4),
                alloc_zeroed_count: alloc_zeroed.0,
                alloc_zeroed_bytes: alloc_zeroed.1,
                sampled_alloc_zeroed_wall_count: alloc_zeroed.2,
                sampled_alloc_zeroed_cpu_count: alloc_zeroed.4,
                estimated_alloc_zeroed_wall_ns: scale(
                    alloc_zeroed.3,
                    alloc_zeroed.0,
                    alloc_zeroed.2,
                ),
                estimated_alloc_zeroed_cpu_ns: scale(
                    alloc_zeroed.5,
                    alloc_zeroed.0,
                    alloc_zeroed.4,
                ),
                dealloc_count: dealloc.0,
                dealloc_bytes: dealloc.1,
                sampled_dealloc_wall_count: dealloc.2,
                sampled_dealloc_cpu_count: dealloc.4,
                estimated_dealloc_wall_ns: scale(dealloc.3, dealloc.0, dealloc.2),
                estimated_dealloc_cpu_ns: scale(dealloc.5, dealloc.0, dealloc.4),
                realloc_count: realloc.0,
                realloc_bytes: realloc.1,
                sampled_realloc_wall_count: realloc.2,
                sampled_realloc_cpu_count: realloc.4,
                estimated_realloc_wall_ns: scale(realloc.3, realloc.0, realloc.2),
                estimated_realloc_cpu_ns: scale(realloc.5, realloc.0, realloc.4),
            })
        }
    }

    impl Drop for AllocDiagnosticsGuard {
        fn drop(&mut self) {
            if self.sample_every != 0 {
                ALLOC_SAMPLE_EVERY.store(0, Ordering::SeqCst);
            }
        }
    }

    pub fn start(sample_every: u64) -> AllocDiagnosticsGuard {
        ALLOC_SAMPLE_EVERY.store(0, Ordering::SeqCst);
        wait_in_flight_zero();
        for shard in &GLOBAL_ALLOC.shards {
            shard.reset();
        }
        ALLOC_SAMPLE_EVERY.store(sample_every, Ordering::Release);
        AllocDiagnosticsGuard { sample_every }
    }
}

use parking_lot::Mutex;
use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::ops::Bound;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use wrapper::kv_engine_wrapper;

use anyhow::{Context, Result, anyhow, bail, ensure};
use clap::{Parser, ValueEnum};
#[cfg(feature = "bench")]
use kv_engine_wrapper::wal::{
    WalExtentPreparationDiagnostics, WalExtentPreparationMode, WalIoDiagnostics,
    WalIoHandleMetadata, WalV8SlidingExtentPreparationDiagnostics,
};
use kv_engine_wrapper::{
    BackupOptions, CreateBackupOutcome, EnablePitrOutcome, MAX_STATUS_PAGE_SIZE,
    PersistedPitrConfig, PitrOptions, PitrResumeOutcome, PitrRuntimeOptions, PitrStatus,
    PitrStatusOptions, PitrWalIoMode, block_on,
    checkpoint::CheckpointOptions,
    compact::{
        CompactionOptions, LeveledCompactionOptions, SimpleLeveledCompactionOptions,
        TieredCompactionOptions,
    },
    iterators::StorageIterator,
    key::{KeySlice, encode_internal_key},
    lsm_storage::{
        CacheAdmission, KvEngine, LsmStorageOptions, ParallelScanOptions, PrefixBloomOptions,
        WriteBatchRecord,
    },
    mem_table::MemTable,
    vlog::ValueSeparationOptions,
    wal::WalIoMode,
};
use rand::prelude::*;
use rand::rngs::StdRng;
use rand_chacha::ChaCha12Rng;
use serde::{Deserialize, Serialize};

const JSON_SCHEMA_V1: &str = "kv-engine.write-perf.v1";
const JSON_SCHEMA_V2: &str = "kv-engine.write-perf.v2";
#[cfg(feature = "bench")]
// Keep in sync with `wal::v8::digest::WAL_V8_HASH_CPU_SAMPLE_RATE`.
const WAL_V8_HASH_CPU_SAMPLE_RATE: u64 = 64;
const GOLDEN_MANIFEST_SCHEMA_V1: &str = "kv-engine.steady-state-golden.v1";
const ENGINE_NAME: &str = "kv-engine";
const STEADY_STATE_SEED_VERSION: &str = "splitmix64-v2";
const STEADY_STATE_OPERATION_STREAM_LABEL: u64 = 0x0180_0001;
const STEADY_STATE_KEY_STREAM_LABEL: u64 = 0x0180_0002;
const WAL_V8_EXTENT_PREPARATION_ENV: &str = "TOYKV_BENCH_V8_EXTENT_PREP";
const WAL_V8_EXTENT_PREPARATION_BYTES_ENV: &str = "TOYKV_BENCH_V8_EXTENT_PREP_BYTES";
const WAL_V8_EXTENT_PREPARATION_CHUNK_BYTES: u64 = 128 * 1024;
const STEADY_STATE_VALUE_STREAM_LABEL: u64 = 0x0180_0003;
const STEADY_STATE_WARMUP_STREAM_LABEL: u64 = 0x0180_0010;
const STEADY_STATE_MEASUREMENT_STREAM_LABEL: u64 = 0x0180_0011;
const STEADY_STATE_ZIPFIAN_EXPONENT: f64 = 0.99;
const RAND_CHACHA_VERSION: &str = "0.3.1";
const PITR_ADMISSION_BARRIER_ERROR: &str = "commit admission is stopped at a PITR barrier";
const PITR_ADMISSION_RETRY_BUDGET: Duration = Duration::from_secs(5);

/// A PITR cutoff rejects commits that have not yet reserved a timestamp. Keep
/// those workload operations intact and retry them while the boundary drains;
/// the retry time remains part of the measured latency and throughput.
fn with_pitr_admission_retry<T>(
    enabled: bool,
    mut attempt: impl FnMut() -> Result<T>,
) -> Result<T> {
    with_pitr_admission_retry_budget(enabled, PITR_ADMISSION_RETRY_BUDGET, &mut attempt)
}

fn is_pitr_admission_barrier_error(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| cause.to_string() == PITR_ADMISSION_BARRIER_ERROR)
}

fn is_wal_rotation_required_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        let msg = cause.to_string();
        msg == "v8 WAL segment rotation required before retrying batch"
            || msg == "v7 WAL segment rotation required before retrying batch"
    })
}

fn with_pitr_admission_retry_budget<T>(
    enabled: bool,
    budget: Duration,
    attempt: &mut impl FnMut() -> Result<T>,
) -> Result<T> {
    let deadline = Instant::now() + budget;
    let mut backoff = Duration::from_micros(50);

    loop {
        match attempt() {
            Ok(value) => return Ok(value),
            Err(error)
                if enabled
                    && (is_pitr_admission_barrier_error(&error)
                        || is_wal_rotation_required_error(&error)) =>
            {
                let now = Instant::now();
                if now >= deadline {
                    let context = if is_wal_rotation_required_error(&error) {
                        format!("WAL segment rotation did not complete within {budget:?}")
                    } else {
                        format!("PITR benchmark admission did not reopen within {budget:?}")
                    };
                    return Err(error.context(context));
                }
                std::thread::sleep(backoff.min(deadline - now));
                backoff = (backoff * 2).min(Duration::from_millis(2));
            }
            Err(error) => return Err(error),
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum OutputFormat {
    Text,
    Json,
    Both,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Preset {
    Smoke,
    Default,
    Large,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum Suite {
    Legacy,
    SteadyState,
}

fn suite_arg_name(suite: Suite) -> &'static str {
    match suite {
        Suite::Legacy => "legacy",
        Suite::SteadyState => "steady-state",
    }
}

fn schema_for_suite(suite: Suite) -> &'static str {
    match suite {
        Suite::Legacy => JSON_SCHEMA_V1,
        Suite::SteadyState => JSON_SCHEMA_V2,
    }
}

#[derive(Clone, Copy, Debug, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum CompactionMode {
    None,
    Simple,
    Leveled,
    Tiered,
}

#[derive(Clone, Copy, Debug, Default, ValueEnum, PartialEq, Eq)]
enum WalIoModeArg {
    #[default]
    Leader,
    Parallel,
}

impl From<WalIoModeArg> for WalIoMode {
    fn from(mode: WalIoModeArg) -> Self {
        match mode {
            WalIoModeArg::Leader => Self::Leader,
            WalIoModeArg::Parallel => Self::Parallel,
        }
    }
}

impl WalIoModeArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Parallel => "parallel",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum PitrFormatArg {
    #[value(name = "v6")]
    V6,
    #[value(name = "v7")]
    V7,
    #[value(name = "v8")]
    V8,
}

impl PitrFormatArg {
    fn version(self) -> u16 {
        match self {
            Self::V6 => 6,
            Self::V7 => 7,
            Self::V8 => 8,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum V8DataBackendArg {
    Worker,
    #[value(name = "solo_direct", alias = "solo-direct")]
    SoloDirect,
    Adaptive,
}

impl V8DataBackendArg {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::SoloDirect => "solo_direct",
            Self::Adaptive => "adaptive",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WalRunInfo {
    format_version: u16,
    io_mode: &'static str,
    v8_data_backend: Option<&'static str>,
    v8_max_inflight_tickets: Option<usize>,
    v8_header_flags: Option<u16>,
    v8_native_prep_permits: Option<usize>,
    v8_native_direct_tokio_point: Option<bool>,
    v8_native_batch_sequencer: Option<bool>,
    v8_native_batch_sequencer_max: Option<usize>,
    pitr_max_segment_bytes: Option<u64>,
    pitr_max_unarchived_bytes: Option<u64>,
    pitr_wal_lane_count: Option<u8>,
}

impl WalRunInfo {
    fn v4(io_mode: WalIoModeArg) -> Self {
        Self {
            format_version: 4,
            io_mode: io_mode.as_str(),
            v8_data_backend: None,
            v8_max_inflight_tickets: None,
            v8_header_flags: None,
            v8_native_prep_permits: None,
            v8_native_direct_tokio_point: None,
            v8_native_batch_sequencer: None,
            v8_native_batch_sequencer_max: None,
            pitr_max_segment_bytes: None,
            pitr_max_unarchived_bytes: None,
            pitr_wal_lane_count: None,
        }
    }

    fn runtime_counters_available(self) -> bool {
        cfg!(feature = "bench") && matches!(self.format_version, 4..=9)
    }

    #[cfg(any(feature = "bench", test))]
    fn supports_v8_diagnostics(self) -> bool {
        matches!(self.format_version, 8 | 9)
    }
}

#[cfg(any(feature = "bench", test))]
fn effective_wal_v8_durability_sample_every(
    explicit_sample_every: Option<u64>,
    cpu_attribution_sample_every: Option<u64>,
    wal_run_info: WalRunInfo,
    progress_ring_enabled: bool,
) -> Option<u64> {
    explicit_sample_every.or_else(|| {
        (wal_run_info.supports_v8_diagnostics()
            && wal_run_info.io_mode == "parallel"
            && !progress_ring_enabled)
            .then_some(cpu_attribution_sample_every)
            .flatten()
    })
}

#[allow(clippy::large_unopt_stack_frames)]
mod cli_args {
    use super::*;

    #[derive(Parser, Debug)]
    #[command(name = "write-perf")]
    pub(super) struct Args {
        #[arg(long)]
        pub(super) bench: Option<String>,
        #[arg(long, value_enum, default_value_t = Suite::Legacy)]
        pub(super) suite: Suite,
        #[arg(long, value_enum, default_value_t = Preset::Default)]
        pub(super) preset: Preset,
        #[arg(long)]
        pub(super) large: bool,
        #[arg(long, default_value = "/tmp/write-perf")]
        pub(super) path: PathBuf,
        #[arg(long)]
        pub(super) no_cleanup: bool,
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        pub(super) output: OutputFormat,
        /// Number of entries (the default PITR preset uses 20000).
        #[arg(long)]
        pub(super) num: Option<usize>,
        #[arg(long)]
        pub(super) reads: Option<usize>,
        #[arg(long)]
        pub(super) duration: Option<u64>,
        #[arg(long)]
        pub(super) scan_num: Option<usize>,
        #[arg(long)]
        pub(super) value_size: Option<usize>,
        #[arg(long)]
        pub(super) threads: Option<usize>,
        #[arg(long)]
        pub(super) tokio_threads: Option<usize>,
        #[arg(long)]
        pub(super) readers: Option<usize>,
        #[arg(long)]
        pub(super) seeks: Option<usize>,
        #[arg(long)]
        pub(super) seek_nexts: Option<usize>,
        #[arg(long, default_value_t = 42)]
        pub(super) seed: u64,
        #[arg(long)]
        pub(super) cache_capacity: Option<u64>,
        #[arg(long)]
        pub(super) target_sst_size: Option<usize>,
        #[arg(long)]
        pub(super) memtable_limit: Option<usize>,
        #[arg(long)]
        pub(super) parallel_scan_max_parallelism: Option<usize>,
        #[arg(long)]
        pub(super) parallel_scan_batch_rows: Option<usize>,
        #[arg(long)]
        pub(super) parallel_scan_batch_bytes: Option<usize>,
        #[arg(long)]
        pub(super) parallel_scan_yield_every_rows: Option<usize>,
        #[arg(long)]
        pub(super) parallel_scan_channel_capacity: Option<usize>,
        #[arg(long)]
        pub(super) wal_batch_size: Option<usize>,
        /// Number of batch-writer threads for `wal_mixed_point_batch` (remaining threads run point
        /// puts).
        #[arg(long)]
        pub(super) mixed_batch_threads: Option<usize>,
        /// Block cache admission policy for parallel scan: force, admit, bypass.
        #[arg(long)]
        pub(super) parallel_scan_cache_admission: Option<String>,
        #[arg(long, value_enum, default_value_t = CompactionMode::Leveled)]
        pub(super) compaction: CompactionMode,
        #[arg(long, conflicts_with = "no_wal")]
        pub(super) wal: bool,
        #[arg(long, conflicts_with = "wal")]
        pub(super) no_wal: bool,
        /// Select the WAL scheduler for WAL comparisons (parallel by default; v6 PITR uses
        /// Leader).
        #[arg(long, value_enum)]
        pub(super) wal_io_mode: Option<WalIoModeArg>,
        /// Fail fast if the active PITR V8 DATA backend does not match this expectation.
        #[arg(long, value_enum, requires = "pitr")]
        pub(super) expected_v8_data_backend: Option<V8DataBackendArg>,
        /// Capture per-sync V8 durability timing without enabling broad profiling.
        /// Requires a bench build and PITR V8 (the default when `--pitr` is used).
        #[arg(long, requires = "pitr")]
        pub(super) wal_sync_diagnostics: bool,
        /// Capture unified T0-T8 durability-cycle trace and slowest-1% request correlation.
        #[arg(long, requires = "pitr")]
        pub(super) wal_durability_cycle_trace: bool,
        /// Client resume (`T8`) sampling cadence for `--wal-durability-cycle-trace` (default: 16).
        #[arg(long, requires = "wal_durability_cycle_trace")]
        pub(super) wal_durability_cycle_client_sample_every: Option<u64>,
        /// Capture V8 submission, digest, and durable-prefix ordering HOL waits.
        /// Requires a bench build with PITR V8 Parallel I/O.
        #[arg(long, requires = "pitr")]
        pub(super) wal_hol_diagnostics: bool,
        /// Sample parallel DATA completion handoff for V7/V8, plus V8 prefix/durability stages.
        /// Requires a bench build with PITR V7 or V8 Parallel I/O.
        #[arg(long, requires = "pitr")]
        pub(super) wal_completion_timeline: bool,
        /// Override the ticket sampling cadence for `--wal-completion-timeline` (default: 128).
        #[arg(long, requires = "wal_completion_timeline")]
        pub(super) wal_completion_timeline_sample_every: Option<u64>,
        /// Sample every Nth completed V8 Parallel durability advance and follower wait.
        /// Captures phase wall/thread CPU time; requires a bench build with PITR V8 Parallel I/O.
        #[arg(long, requires = "pitr")]
        pub(super) wal_v8_durability_sample_every: Option<u64>,
        /// Sample every Nth V7/V8 Parallel Point producer operation and selected WAL worker
        /// phases. Emits per-phase wall/thread CPU and reuses V8 durability phase sampling when
        /// applicable.
        #[arg(long, requires = "pitr")]
        pub(super) wal_cpu_attribution_sample_every: Option<u64>,
        /// Select a single low-overhead monotonic producer/MemTable stage probe
        /// (requires a bench build and PITR V8 Parallel I/O).
        #[arg(long, requires = "pitr")]
        pub(super) producer_stage_probe: Option<String>,
        /// Sampling interval for `--producer-stage-probe` (defaults to 256 when omitted).
        #[arg(long, requires = "producer_stage_probe")]
        pub(super) producer_stage_probe_sample_every: Option<u64>,
        /// Sample every Nth acquisition of the selected hot WAL/MVCC mutexes.
        /// Emits lock acquisition/contended estimates, wall wait and hold histograms. Requires a
        /// bench build and PITR V7/V8 Parallel I/O.
        #[arg(long, requires = "pitr")]
        pub(super) mutex_lock_sample_every: Option<u64>,
        /// Sample every Nth Rust global allocator operation per shard and operation kind (`alloc`,
        /// `alloc_zeroed`, `dealloc`, `realloc`) with alternating CPU-only and wall-only brackets.
        /// Requires building `write-perf` with `--features bench-alloc` and selecting a supported
        /// WAL workload (`wal_concurrent`, `wal_async_point`, `wal_batch_concurrent`,
        /// `wal_mixed_point_batch`); results are emitted in `--output json` or `--output both`.
        #[arg(long)]
        pub(super) alloc_sample_every: Option<u64>,
        /// Sample every Nth commit timestamp through synchronous MVCC publication.
        /// Captures publication order, frontier distance, lock wait, spin, and condition-variable
        /// data.
        #[arg(long)]
        pub(super) mvcc_publication_sample_every: Option<u64>,
        /// Capture all commit-order stages for the first bounded number of Point puts.
        /// Requires a bench build, PITR, and a Linux target.
        #[arg(long, requires = "pitr")]
        pub(super) commit_order_trace_limit: Option<u64>,
        #[arg(long)]
        pub(super) vlog: bool,
        #[arg(long)]
        pub(super) profile: bool,
        /// Enable PITR for wal_concurrent or wal_batch_concurrent, bootstrapping a
        /// repository next to the database. Without this the harness opens with
        /// `pitr_repository: None`, so no PITR path - and no segment digest - is
        /// exercised at all, whatever the build contains.
        #[arg(long)]
        pub(super) pitr: bool,
        /// PITR format for WAL comparisons (v8 default; v6/v7 compatibility controls).
        #[arg(long, value_enum, requires = "pitr")]
        pub(super) pitr_format: Option<PitrFormatArg>,
        /// Explicit PITR max segment bytes override (defaults to workload-sized single segment).
        #[arg(long, requires = "pitr")]
        pub(super) pitr_max_segment_bytes: Option<u64>,
        /// Explicit PITR max unarchived/source-spool bytes override (defaults to 5 × segment ×
        /// lanes).
        #[arg(long, requires = "pitr")]
        pub(super) pitr_max_unarchived_bytes: Option<u64>,
        /// Run `wal_async_point` in fixed-window timed steady-state mode using `--warmup-secs` and
        /// `--measurement-secs`, separating in-window ops from post-deadline drain.
        #[arg(long)]
        pub(super) timed_steady: bool,
        #[arg(long)]
        pub(super) clients: Option<usize>,
        #[arg(long)]
        pub(super) warmup_secs: Option<u64>,
        #[arg(long)]
        pub(super) measurement_secs: Option<u64>,
        #[arg(long)]
        pub(super) operation_mix: Option<String>,
        #[arg(long)]
        pub(super) operation_mix_period: Option<usize>,
        #[arg(long)]
        pub(super) scan_limit: Option<usize>,
        #[arg(long)]
        pub(super) latency_sample_every: Option<usize>,
        /// Target aggregate offered load (ops/sec) for `wal_concurrent` to avoid coordinated
        /// omission.
        #[arg(long)]
        pub(super) offered_rate_ops_per_sec: Option<u64>,
        #[arg(long)]
        pub(super) settle_timeout_secs: Option<u64>,
        #[arg(long)]
        pub(super) transaction_hot_set: Option<usize>,
        #[arg(long)]
        pub(super) transaction_reads: Option<usize>,
        #[arg(long)]
        pub(super) transaction_updates: Option<usize>,
        #[arg(long)]
        pub(super) transaction_retries: Option<usize>,
        #[arg(long)]
        pub(super) prepare_golden: bool,
        #[arg(long)]
        pub(super) golden_path: Option<PathBuf>,
        #[arg(long)]
        pub(super) clone_golden: bool,
        /// Validate a write-perf JSONL artifact and exit without running workloads.
        #[arg(long)]
        pub(super) validate_json: Option<PathBuf>,
    }
}
use cli_args::Args;

#[derive(Clone, Debug)]
struct HarnessConfig {
    suite: Suite,
    preset_name: &'static str,
    run_id: String,
    base_path: PathBuf,
    cleanup: bool,
    output: OutputFormat,
    num: usize,
    reads: usize,
    duration_secs: u64,
    scan_num: usize,
    value_size: usize,
    threads: usize,
    tokio_threads: usize,
    readers: usize,
    seeks: usize,
    seek_nexts: usize,
    seed: u64,
    cache_capacity: u64,
    target_sst_size: usize,
    memtable_limit: usize,
    parallel_scan_max_parallelism: usize,
    parallel_scan_batch_rows: usize,
    parallel_scan_batch_bytes: usize,
    parallel_scan_yield_every_rows: usize,
    parallel_scan_channel_capacity: usize,
    wal_batch_size: usize,
    mixed_batch_threads: Option<usize>,
    parallel_scan_cache_admission: String,
    compaction: CompactionMode,
    wal_override: Option<bool>,
    wal_io_mode: WalIoModeArg,
    wal_io_mode_explicit: bool,
    expected_v8_data_backend: Option<V8DataBackendArg>,
    wal_sync_diagnostics: bool,
    #[cfg_attr(not(feature = "bench"), allow(dead_code))]
    wal_durability_cycle_trace: bool,
    #[cfg_attr(not(feature = "bench"), allow(dead_code))]
    wal_durability_cycle_client_sample_every: u64,
    wal_hol_diagnostics: bool,
    wal_completion_timeline: bool,
    wal_completion_timeline_sample_every: Option<u64>,
    wal_v8_durability_sample_every: Option<u64>,
    wal_cpu_attribution_sample_every: Option<u64>,
    producer_stage_probe: Option<String>,
    producer_stage_probe_sample_every: Option<u64>,
    mutex_lock_sample_every: Option<u64>,
    alloc_sample_every: Option<u64>,
    mvcc_publication_sample_every: Option<u64>,
    commit_order_trace_limit: Option<u64>,
    vlog_override: bool,
    profile: bool,
    pitr: bool,
    pitr_format: Option<PitrFormatArg>,
    pitr_max_segment_bytes: Option<u64>,
    pitr_max_unarchived_bytes: Option<u64>,
    timed_steady: bool,
    clients: usize,
    warmup_secs: u64,
    measurement_secs: u64,
    operation_mix: Option<String>,
    operation_mix_period: usize,
    scan_limit: usize,
    latency_sample_every: Option<usize>,
    offered_rate_ops_per_sec: Option<u64>,
    settle_timeout_secs: Option<u64>,
    transaction_hot_set: usize,
    transaction_reads: usize,
    transaction_updates: usize,
    transaction_retries: usize,
    prepare_golden: bool,
    golden_path: Option<PathBuf>,
    clone_golden: bool,
    num_overridden: bool,
    value_size_overridden: bool,
}

impl HarnessConfig {
    fn from_args(args: Args) -> Self {
        let preset = if args.large {
            Preset::Large
        } else {
            args.preset
        };
        let (
            preset_name,
            num,
            reads,
            duration_secs,
            scan_num,
            value_size,
            clients,
            warmup_secs,
            measurement_secs,
        ) = match (args.suite, preset) {
            (Suite::Legacy, Preset::Smoke) => ("smoke", 10_000, 10_000, 1, 10_000, 1024, 4, 0, 1),
            (Suite::Legacy, Preset::Default) => {
                let num = if args.pitr { 20_000 } else { 200_000 };
                ("default", num, 100_000, 5, 100_000, 1024, 4, 0, 5)
            }
            (Suite::Legacy, Preset::Large) => {
                ("large", 2_000_000, 500_000, 10, 1_000_000, 1024, 4, 0, 10)
            }
            (Suite::SteadyState, Preset::Smoke) => {
                ("smoke", 10_000, 10_000, 1, 10_000, 400, 1, 0, 1)
            }
            (Suite::SteadyState, Preset::Default) => (
                "default", 1_000_000, 100_000, 180, 1_000_000, 400, 16, 60, 180,
            ),
            (Suite::SteadyState, Preset::Large) => (
                "large", 2_000_000, 500_000, 900, 2_000_000, 400, 64, 300, 900,
            ),
        };
        let run_ms = unix_epoch_ms();
        let wal_override = match (args.wal, args.no_wal) {
            (true, false) => Some(true),
            (false, true) => Some(false),
            _ => None,
        };
        let wal_io_mode_explicit = args.wal_io_mode.is_some();
        let wal_io_mode = args.wal_io_mode.unwrap_or_else(|| {
            if args.pitr && args.pitr_format == Some(PitrFormatArg::V6) {
                WalIoModeArg::Leader
            } else {
                WalIoModeArg::Parallel
            }
        });

        Self {
            suite: args.suite,
            preset_name,
            run_id: format!("{run_ms}"),
            base_path: args.path,
            cleanup: !args.no_cleanup,
            output: args.output,
            num: args.num.unwrap_or(num),
            reads: args.reads.unwrap_or(reads),
            duration_secs: args.duration.unwrap_or(duration_secs),
            scan_num: args.scan_num.unwrap_or(scan_num),
            value_size: args.value_size.unwrap_or(value_size),
            threads: args.threads.unwrap_or(4),
            tokio_threads: args.tokio_threads.unwrap_or(4),
            readers: args.readers.unwrap_or(4),
            seeks: args.seeks.unwrap_or(10_000),
            seek_nexts: args.seek_nexts.unwrap_or(10),
            seed: args.seed,
            cache_capacity: args.cache_capacity.unwrap_or(8192),
            target_sst_size: args.target_sst_size.unwrap_or(1 << 20),
            memtable_limit: args.memtable_limit.unwrap_or(2),
            parallel_scan_max_parallelism: args.parallel_scan_max_parallelism.unwrap_or_else(
                || {
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(1)
                        .min(8)
                },
            ),
            parallel_scan_batch_rows: args.parallel_scan_batch_rows.unwrap_or(128),
            parallel_scan_batch_bytes: args.parallel_scan_batch_bytes.unwrap_or(256 * 1024),
            parallel_scan_yield_every_rows: args.parallel_scan_yield_every_rows.unwrap_or(1024),
            parallel_scan_channel_capacity: args.parallel_scan_channel_capacity.unwrap_or(4),
            wal_batch_size: args.wal_batch_size.unwrap_or(1000),
            mixed_batch_threads: args.mixed_batch_threads,
            parallel_scan_cache_admission: args
                .parallel_scan_cache_admission
                .unwrap_or_else(|| "bypass".to_string()),
            compaction: args.compaction,
            wal_override,
            wal_io_mode,
            wal_io_mode_explicit,
            expected_v8_data_backend: args.expected_v8_data_backend,
            wal_sync_diagnostics: args.wal_sync_diagnostics,
            wal_durability_cycle_trace: args.wal_durability_cycle_trace,
            wal_durability_cycle_client_sample_every: args
                .wal_durability_cycle_client_sample_every
                .unwrap_or(16),
            wal_hol_diagnostics: args.wal_hol_diagnostics,
            wal_completion_timeline: args.wal_completion_timeline,
            wal_completion_timeline_sample_every: args.wal_completion_timeline_sample_every,
            wal_v8_durability_sample_every: args.wal_v8_durability_sample_every,
            wal_cpu_attribution_sample_every: args.wal_cpu_attribution_sample_every,
            producer_stage_probe: args.producer_stage_probe,
            producer_stage_probe_sample_every: args.producer_stage_probe_sample_every,
            mutex_lock_sample_every: args.mutex_lock_sample_every,
            alloc_sample_every: args.alloc_sample_every,
            mvcc_publication_sample_every: args.mvcc_publication_sample_every,
            commit_order_trace_limit: args.commit_order_trace_limit,
            vlog_override: args.vlog,
            profile: args.profile,
            pitr: args.pitr,
            pitr_format: args.pitr_format,
            pitr_max_segment_bytes: args.pitr_max_segment_bytes,
            pitr_max_unarchived_bytes: args.pitr_max_unarchived_bytes,
            timed_steady: args.timed_steady,
            clients: args.clients.unwrap_or(clients),
            warmup_secs: args.warmup_secs.unwrap_or(warmup_secs),
            measurement_secs: args.measurement_secs.unwrap_or(measurement_secs),
            operation_mix: args.operation_mix,
            operation_mix_period: args.operation_mix_period.unwrap_or(1000),
            scan_limit: args.scan_limit.unwrap_or(10),
            latency_sample_every: args.latency_sample_every.or(match args.suite {
                Suite::Legacy => None,
                Suite::SteadyState => Some(1000),
            }),
            offered_rate_ops_per_sec: args.offered_rate_ops_per_sec,
            settle_timeout_secs: args.settle_timeout_secs,
            transaction_hot_set: args
                .transaction_hot_set
                .unwrap_or(128.min(args.num.unwrap_or(num))),
            transaction_reads: args.transaction_reads.unwrap_or(5),
            transaction_updates: args.transaction_updates.unwrap_or(5),
            transaction_retries: args.transaction_retries.unwrap_or(0),
            prepare_golden: args.prepare_golden,
            golden_path: args.golden_path,
            clone_golden: args.clone_golden,
            num_overridden: args.num.is_some(),
            value_size_overridden: args.value_size.is_some(),
        }
    }

    fn path_for(&self, workload: &str) -> PathBuf {
        self.base_path.join(workload)
    }

    fn build_options(&self, wal: bool, vlog: bool) -> LsmStorageOptions {
        let enable_wal = if wal {
            true
        } else {
            self.wal_override
                .unwrap_or(matches!(self.suite, Suite::SteadyState))
        };
        let enable_vlog = vlog || self.vlog_override;

        LsmStorageOptions {
            block_size: 4096,
            target_sst_size: self.target_sst_size,
            num_memtable_limit: self.memtable_limit,
            compaction_options: match self.compaction {
                CompactionMode::None => CompactionOptions::NoCompaction,
                CompactionMode::Simple => {
                    CompactionOptions::Simple(SimpleLeveledCompactionOptions {
                        size_ratio_percent: 200,
                        level0_file_num_compaction_trigger: 4,
                        max_levels: 6,
                    })
                }
                CompactionMode::Leveled => CompactionOptions::Leveled(LeveledCompactionOptions {
                    level_size_multiplier: 2,
                    level0_file_num_compaction_trigger: 4,
                    max_levels: 6,
                    base_level_size_mb: 128,
                }),
                CompactionMode::Tiered => CompactionOptions::Tiered(TieredCompactionOptions {
                    num_tiers: 3,
                    max_size_amplification_percent: 200,
                    size_ratio: 2,
                    min_merge_width: 2,
                    max_merge_width: None,
                }),
            },
            enable_wal,
            pitr_repository: None,
            pitr_writer_format: match self.pitr_format.unwrap_or(PitrFormatArg::V8) {
                PitrFormatArg::V6 => kv_engine::pitr::api::PitrWriterFormat::V6,
                PitrFormatArg::V7 => kv_engine::pitr::api::PitrWriterFormat::V7,
                PitrFormatArg::V8 => kv_engine::pitr::api::PitrWriterFormat::V8,
            },
            serializable: false,
            value_separation: if enable_vlog {
                Some(ValueSeparationOptions {
                    enabled: true,
                    min_value_size: 1024,
                    max_value_size: 64 * 1024,
                    max_vlog_file_size: 64 * 1024 * 1024,
                    gc_threshold_ratio: 0.4,
                    max_open_vlog_files: 4,
                    value_cache_capacity_bytes: 16 * 1024 * 1024,
                })
            } else {
                None
            },
            manifest_snapshot_threshold_bytes: 4 << 20,
            block_cache_capacity: self.cache_capacity,
            enable_cache_backfill: true,
            prefix_bloom: PrefixBloomOptions::default(),
            ..Default::default()
        }
    }

    fn parallel_scan_options(&self) -> ParallelScanOptions {
        let cache_admission = match self.parallel_scan_cache_admission.as_str() {
            "force" => CacheAdmission::Force,
            "admit" => CacheAdmission::Admit,
            "bypass" => CacheAdmission::Bypass,
            other => panic!(
                "invalid --parallel-scan-cache-admission value: {other:?} \
                 (expected force, admit, or bypass)"
            ),
        };

        #[allow(clippy::needless_update)]
        ParallelScanOptions {
            max_parallelism: self.parallel_scan_max_parallelism,
            batch_rows: self.parallel_scan_batch_rows,
            batch_bytes: self.parallel_scan_batch_bytes,
            yield_every_rows: self.parallel_scan_yield_every_rows,
            channel_capacity: self.parallel_scan_channel_capacity,
            cache_admission,
            ..Default::default()
        }
    }
}

type WorkloadFn = fn(&HarnessConfig) -> Result<Vec<BenchMeasurement>>;

#[derive(Debug)]
struct WorkloadSpec {
    name: &'static str,
    aliases: &'static [&'static str],
    suite: Suite,
    requires_wal: bool,
    run: WorkloadFn,
}

const WORKLOADS: &[WorkloadSpec] = &[
    WorkloadSpec {
        name: "scan",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_scan,
    },
    WorkloadSpec {
        name: "parallel_scan",
        aliases: &["pscan"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_parallel_scan,
    },
    WorkloadSpec {
        name: "concurrent_rw_no_wal",
        aliases: &["rw_no_wal"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_concurrent_rw_no_wal,
    },
    WorkloadSpec {
        name: "concurrent_rw_wal",
        aliases: &["rw_wal"],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_concurrent_rw_wal,
    },
    WorkloadSpec {
        name: "wal_throughput",
        aliases: &["wal"],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_wal_throughput,
    },
    WorkloadSpec {
        name: "wal_concurrent",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_wal_concurrent,
    },
    WorkloadSpec {
        name: "wal_async_point",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_wal_async_point,
    },
    WorkloadSpec {
        name: "wal_batch_concurrent",
        aliases: &["wal_batch"],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_wal_batch_concurrent,
    },
    WorkloadSpec {
        name: "wal_mixed_point_batch",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_wal_mixed_point_batch,
    },
    WorkloadSpec {
        name: "wal_batch_delete_concurrent",
        aliases: &["wal_batch_delete"],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_wal_batch_delete_concurrent,
    },
    WorkloadSpec {
        name: "memtable_publish_concurrent",
        aliases: &["memtable_publish"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_memtable_publish_concurrent,
    },
    WorkloadSpec {
        name: "memtable_publish_delete_concurrent",
        aliases: &["memtable_publish_delete"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_memtable_publish_delete_concurrent,
    },
    WorkloadSpec {
        name: "crud_phase_batch_writes",
        aliases: &["crud_phase_batch"],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_crud_phase_batch_writes,
    },
    WorkloadSpec {
        name: "crud_bench_batch_create_100",
        aliases: &["crud_batch_create_100"],
        suite: Suite::Legacy,
        requires_wal: true,
        run: run_crud_bench_batch_create_100,
    },
    WorkloadSpec {
        name: "vlog_gc",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_vlog_gc,
    },
    WorkloadSpec {
        name: "vlog_concurrent_gc",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_vlog_concurrent_gc,
    },
    WorkloadSpec {
        name: "fillseq",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_fillseq,
    },
    WorkloadSpec {
        name: "fillrandom",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_fillrandom,
    },
    WorkloadSpec {
        name: "readrandom",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_readrandom,
    },
    WorkloadSpec {
        name: "readwhilewriting",
        aliases: &["rww"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_readwhilewriting,
    },
    WorkloadSpec {
        name: "readrandomwriterandom",
        aliases: &["rwrw"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_readrandomwriterandom,
    },
    WorkloadSpec {
        name: "seekrandom",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_seekrandom,
    },
    WorkloadSpec {
        name: "overwrite",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_overwrite,
    },
    WorkloadSpec {
        name: "readseq",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_readseq,
    },
    WorkloadSpec {
        name: "readseq_validate_order",
        aliases: &["readreverse"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_readseq_validate_order,
    },
    WorkloadSpec {
        name: "readmissing",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_readmissing,
    },
    WorkloadSpec {
        name: "idle",
        aliases: &[],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_idle,
    },
    WorkloadSpec {
        name: "point_read_missing_in_range",
        aliases: &["readmissing_in_range"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_point_read_missing_in_range,
    },
    WorkloadSpec {
        name: "point_read_uniform",
        aliases: &["readuniform"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_point_read_uniform,
    },
    WorkloadSpec {
        name: "point_read_zipfian",
        aliases: &["readzipfian"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_point_read_zipfian,
    },
    WorkloadSpec {
        name: "range_scan_uniform",
        aliases: &["scanuniform"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_range_scan_uniform,
    },
    WorkloadSpec {
        name: "read_heavy_zipfian",
        aliases: &["readheavy"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_read_heavy_zipfian,
    },
    WorkloadSpec {
        name: "balanced_zipfian",
        aliases: &["balanced"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_balanced_zipfian,
    },
    WorkloadSpec {
        name: "update_heavy_zipfian",
        aliases: &["updateheavy"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_update_heavy_zipfian,
    },
    WorkloadSpec {
        name: "sustained_ingest",
        aliases: &["ingest"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_sustained_ingest,
    },
    WorkloadSpec {
        name: "transaction_contention",
        aliases: &["txn_contention"],
        suite: Suite::SteadyState,
        requires_wal: false,
        run: run_transaction_contention,
    },
    WorkloadSpec {
        name: "seekrandomwhilewriting",
        aliases: &["seekww"],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_seekrandomwhilewriting,
    },
    WorkloadSpec {
        name: "deleterandom",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_deleterandom,
    },
    WorkloadSpec {
        name: "compact",
        aliases: &[],
        suite: Suite::Legacy,
        requires_wal: false,
        run: run_compact,
    },
];

#[derive(Clone)]
struct BenchMeasurement {
    record: MeasurementRecord,
    summary: String,
}

#[derive(Clone, Serialize)]
struct MeasurementRecord {
    schema: &'static str,
    unix_epoch_ms: u64,
    run_id: String,
    suite: Suite,
    workload: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    phase: Option<&'static str>,
    measurement: String,
    preset: &'static str,
    engine: &'static str,
    engine_options: EngineOptionsRecord,
    params: MeasurementParams,
    #[serde(skip_serializing_if = "Option::is_none")]
    task: Option<SteadyStateTaskRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    latency: Option<LatencyRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    throughput: Option<ThroughputRecord>,
    result: MeasurementResult,
    #[serde(skip_serializing_if = "Option::is_none")]
    validation: Option<ValidationRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    drain: Option<DrainRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    golden_manifest: Option<GoldenManifestRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    post_warmup_baseline: Option<GoldenBaselineRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    counter_snapshots: Option<CounterSnapshotsRecord>,
    counters: MeasurementCounters,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct EngineOptionsRecord {
    wal: bool,
    #[serde(default)]
    serializable: bool,
    value_separation: bool,
    compaction: String,
    target_sst_size: usize,
    memtable_limit: usize,
    cache_capacity: u64,
}

#[derive(Serialize)]
struct LegacyEngineOptionsRecord<'a> {
    wal: bool,
    value_separation: bool,
    compaction: &'a str,
    target_sst_size: usize,
    memtable_limit: usize,
    cache_capacity: u64,
}

impl<'a> From<&'a EngineOptionsRecord> for LegacyEngineOptionsRecord<'a> {
    fn from(options: &'a EngineOptionsRecord) -> Self {
        Self {
            wal: options.wal,
            value_separation: options.value_separation,
            compaction: &options.compaction,
            target_sst_size: options.target_sst_size,
            memtable_limit: options.memtable_limit,
            cache_capacity: options.cache_capacity,
        }
    }
}

#[derive(Clone, Default, Serialize)]
struct MeasurementParams {
    num: Option<usize>,
    reads: Option<usize>,
    value_size: Option<usize>,
    batch_size: Option<usize>,
    duration_secs: Option<u64>,
    threads: Option<usize>,
    readers: Option<usize>,
    clients: Option<usize>,
    seeks: Option<usize>,
    seek_nexts: Option<usize>,
    seed: Option<u64>,
    rng_algorithm: Option<&'static str>,
    seed_derivation: Option<&'static str>,
    key_selection: Option<&'static str>,
    warmup_secs: Option<u64>,
    measurement_secs: Option<u64>,
    operation_mix: Option<String>,
    operation_mix_period: Option<usize>,
    scan_limit: Option<usize>,
    latency_sample_every: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    offered_rate_ops_per_sec: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_format_version: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_io_mode: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_data_backend: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_max_inflight_tickets: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_header_flags: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_native_prep_permits: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_native_direct_tokio_point: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_native_batch_sequencer: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_native_batch_sequencer_max: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pitr_max_segment_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pitr_max_unarchived_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pitr_wal_lane_count: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_runtime_counters_available: Option<bool>,
    settle_timeout_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_hot_set: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_reads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_updates: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_retries: Option<usize>,
    parallel_scan_max_parallelism: Option<usize>,
    parallel_scan_batch_rows: Option<usize>,
    parallel_scan_batch_bytes: Option<usize>,
    parallel_scan_yield_every_rows: Option<usize>,
    parallel_scan_channel_capacity: Option<usize>,
    parallel_scan_cache_admission: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
struct AllocDiagnosticsSnapshot {
    sample_every: u64,
    thread_cpu_time_supported: bool,
    alloc_count: u64,
    alloc_bytes: u64,
    sampled_alloc_wall_count: u64,
    sampled_alloc_cpu_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_alloc_wall_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_alloc_cpu_ns: Option<u64>,
    alloc_zeroed_count: u64,
    alloc_zeroed_bytes: u64,
    sampled_alloc_zeroed_wall_count: u64,
    sampled_alloc_zeroed_cpu_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_alloc_zeroed_wall_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_alloc_zeroed_cpu_ns: Option<u64>,
    dealloc_count: u64,
    dealloc_bytes: u64,
    sampled_dealloc_wall_count: u64,
    sampled_dealloc_cpu_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_dealloc_wall_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_dealloc_cpu_ns: Option<u64>,
    realloc_count: u64,
    realloc_bytes: u64,
    sampled_realloc_wall_count: u64,
    sampled_realloc_cpu_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_realloc_wall_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_realloc_cpu_ns: Option<u64>,
}

#[derive(Clone, Default, Serialize)]
struct MeasurementResult {
    load_elapsed_ms: Option<f64>,
    measure_elapsed_ms: f64,
    write_elapsed_ms: Option<f64>,
    gc_elapsed_ms: Option<f64>,
    ops: Option<u64>,
    ops_per_sec: Option<f64>,
    entries: Option<u64>,
    entries_per_sec: Option<f64>,
    reads: Option<u64>,
    reads_per_sec: Option<f64>,
    writes: Option<u64>,
    writes_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    found: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_nexts: Option<u64>,
    gc_rounds: Option<u64>,
    parallel_scan_planned_shards: Option<usize>,
    parallel_scan_max_shard_rows: Option<u64>,
    parallel_scan_min_shard_rows: Option<u64>,
    parallel_scan_max_shard_bytes: Option<u64>,
    parallel_scan_min_shard_bytes: Option<u64>,
    parallel_scan_max_shard_elapsed_ms: Option<f64>,
    parallel_scan_min_shard_elapsed_ms: Option<f64>,
    parallel_scan_max_active_iterators: Option<u64>,
    parallel_scan_max_shard_block_cache_hits: Option<u64>,
    parallel_scan_max_shard_block_cache_misses: Option<u64>,
    parallel_scan_max_shard_cache_admitted: Option<u64>,
    parallel_scan_max_shard_cache_rejected: Option<u64>,
    parallel_scan_max_shard_cache_evicted: Option<u64>,
    parallel_scan_max_shard_block_loads: Option<u64>,
    parallel_scan_max_shard_sst_switches: Option<u64>,
    parallel_scan_coordinator_wait_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    process_cpu_user_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    process_cpu_system_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    voluntary_ctx_switches: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    involuntary_ctx_switches: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_pipeline: Option<WalPipelineRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_v8_digest: Option<WalV8DigestRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mutex_lock_diagnostics:
        Option<kv_engine_wrapper::wal::mutex_diagnostics::MutexLockDiagnosticsSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    alloc_diagnostics: Option<AllocDiagnosticsSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    service_latency: Option<LatencyRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schedule_lag: Option<LatencyRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mixed_wal: Option<MixedWalResultRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    measure_window_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    drain_elapsed_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ops_total_including_drain: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ops_completed_in_drain: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pitr_barrier_retry_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pitr_barrier_retry_wait_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_rotation_retry_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_rotation_retry_wait_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rotation_flush_stall: Option<RotationFlushStallRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_pipeline_includes_drain: Option<bool>,
}

#[derive(Clone, Serialize)]
struct StallPhaseRecord {
    count: u64,
    total_ms: f64,
    max_ms: f64,
    mean_ms: f64,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::StallPhaseSnapshot> for StallPhaseRecord {
    fn from(s: kv_engine_wrapper::StallPhaseSnapshot) -> Self {
        let total_ms = s.total_ns as f64 / 1e6;
        let max_ms = s.max_ns as f64 / 1e6;
        let mean_ms = if s.count > 0 {
            total_ms / s.count as f64
        } else {
            0.0
        };
        Self {
            count: s.count,
            total_ms,
            max_ms,
            mean_ms,
        }
    }
}

#[derive(Clone, Serialize)]
struct RotationEventRecord {
    segment_id: u64,
    successor_segment_id: u64,
    lane_count: u8,
    started_offset_ms: f64,
    admission_stopped_clipped_ms: f64,
    seal_wait_state_lock_full_ms: f64,
    seal_prepare_full_ms: f64,
    seal_read_and_hash_full_ms: f64,
    seal_stage_sidecar_full_ms: f64,
    seal_truncate_sync_wal_full_ms: f64,
    seal_publish_sidecar_full_ms: f64,
    seal_persist_manifest_full_ms: f64,
    seal_create_successor_wal_full_ms: f64,
    seal_start_successor_workers_full_ms: f64,
    install_successor_full_ms: f64,
    seal_total_full_ms: f64,
    archive_clipped_ms: f64,
    incremental_seal_hit: bool,
    incremental_seal_background_scanned_bytes: u64,
    incremental_seal_rotation_tail_bytes: u64,
    incremental_seal_quota_pause_count: u64,
    incremental_seal_fallback_reason: String,
    archive_async_enqueued: bool,
    archive_queue_depth_at_enqueue: u64,
    archive_backpressure_wait_ms: f64,
    pitr_barrier_lock_wait_ms: f64,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::RotationEventSnapshot> for RotationEventRecord {
    fn from(e: kv_engine_wrapper::RotationEventSnapshot) -> Self {
        Self {
            segment_id: e.segment_id,
            successor_segment_id: e.successor_segment_id,
            lane_count: e.lane_count,
            started_offset_ms: e.started_offset_ns as f64 / 1e6,
            admission_stopped_clipped_ms: e.admission_stopped_ns as f64 / 1e6,
            seal_wait_state_lock_full_ms: e.seal_wait_state_lock_ns as f64 / 1e6,
            seal_prepare_full_ms: e.seal_prepare_ns as f64 / 1e6,
            seal_read_and_hash_full_ms: e.seal_read_and_hash_ns as f64 / 1e6,
            seal_stage_sidecar_full_ms: e.seal_stage_sidecar_ns as f64 / 1e6,
            seal_truncate_sync_wal_full_ms: e.seal_truncate_sync_wal_ns as f64 / 1e6,
            seal_publish_sidecar_full_ms: e.seal_publish_sidecar_ns as f64 / 1e6,
            seal_persist_manifest_full_ms: e.seal_persist_manifest_ns as f64 / 1e6,
            seal_create_successor_wal_full_ms: e.seal_create_successor_wal_ns as f64 / 1e6,
            seal_start_successor_workers_full_ms: e.seal_start_successor_workers_ns as f64 / 1e6,
            install_successor_full_ms: e.install_successor_ns as f64 / 1e6,
            seal_total_full_ms: e.seal_total_ns as f64 / 1e6,
            archive_clipped_ms: e.archive_ns as f64 / 1e6,
            incremental_seal_hit: e.incremental_seal_hit,
            incremental_seal_background_scanned_bytes: e.incremental_seal_background_scanned_bytes,
            incremental_seal_rotation_tail_bytes: e.incremental_seal_rotation_tail_bytes,
            incremental_seal_quota_pause_count: e.incremental_seal_quota_pause_count,
            incremental_seal_fallback_reason: e.incremental_seal_fallback_reason.to_owned(),
            archive_async_enqueued: e.archive_async_enqueued,
            archive_queue_depth_at_enqueue: e.archive_queue_depth_at_enqueue,
            archive_backpressure_wait_ms: e.archive_backpressure_wait_ns as f64 / 1e6,
            pitr_barrier_lock_wait_ms: e.pitr_barrier_lock_wait_ns as f64 / 1e6,
        }
    }
}

#[derive(Clone, Serialize)]
struct LockHolderStatRecord {
    lock: String,
    holder: String,
    category: String,
    wait_count: u64,
    wait_total_ms: f64,
    wait_max_ms: f64,
    hold_count: u64,
    hold_total_ms: f64,
    hold_max_ms: f64,
    sync_archive_count: u64,
    sync_archive_total_ms: f64,
    sync_archive_max_ms: f64,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::LockHolderStatSnapshot> for LockHolderStatRecord {
    fn from(s: kv_engine_wrapper::LockHolderStatSnapshot) -> Self {
        Self {
            lock: s.lock.to_owned(),
            holder: s.holder.to_owned(),
            category: s.category.to_owned(),
            wait_count: s.wait_count,
            wait_total_ms: s.wait_total_ns as f64 / 1e6,
            wait_max_ms: s.wait_max_ns as f64 / 1e6,
            hold_count: s.hold_count,
            hold_total_ms: s.hold_total_ns as f64 / 1e6,
            hold_max_ms: s.hold_max_ns as f64 / 1e6,
            sync_archive_count: s.sync_archive_count,
            sync_archive_total_ms: s.sync_archive_total_ns as f64 / 1e6,
            sync_archive_max_ms: s.sync_archive_max_ns as f64 / 1e6,
        }
    }
}

#[derive(Clone, Serialize)]
struct LockEventRecord {
    lock: String,
    holder: String,
    category: String,
    rotation_id: Option<u64>,
    wait_started_offset_ms: f64,
    acquired_offset_ms: f64,
    wait_ms: f64,
    hold_ms: f64,
    blocking_holder: Option<String>,
    other_lock_holder: Option<String>,
    sync_archive_ms: f64,
    sync_archive_segments: u32,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::LockEventSnapshot> for LockEventRecord {
    fn from(e: kv_engine_wrapper::LockEventSnapshot) -> Self {
        Self {
            lock: e.lock.to_owned(),
            holder: e.holder.to_owned(),
            category: e.category.to_owned(),
            rotation_id: e.rotation_id,
            wait_started_offset_ms: e.wait_started_offset_ns as f64 / 1e6,
            acquired_offset_ms: e.acquired_offset_ns as f64 / 1e6,
            wait_ms: e.wait_ns as f64 / 1e6,
            hold_ms: e.hold_ns as f64 / 1e6,
            blocking_holder: e.blocking_holder.map(str::to_owned),
            other_lock_holder: e.other_lock_holder.map(str::to_owned),
            sync_archive_ms: e.sync_archive_ns as f64 / 1e6,
            sync_archive_segments: e.sync_archive_segments,
        }
    }
}

#[derive(Clone, Serialize)]
struct RotationFlushStallRecord {
    pitr_barrier_lock_wait: StallPhaseRecord,
    pitr_admission_stopped: StallPhaseRecord,
    pitr_stop_admission_capture: StallPhaseRecord,
    pitr_reconcile_before_seal: StallPhaseRecord,
    v8_seal_sync_wal: StallPhaseRecord,
    v8_seal_persist_active_boundary: StallPhaseRecord,
    v8_seal_wait_segments_lock: StallPhaseRecord,
    v8_seal_wait_state_lock: StallPhaseRecord,
    v8_seal_wait_active_memtable_lock: StallPhaseRecord,
    v8_seal_prepare: StallPhaseRecord,
    v8_seal_read_and_hash: StallPhaseRecord,
    v8_seal_stage_sidecar: StallPhaseRecord,
    v8_seal_persist_started: StallPhaseRecord,
    v8_seal_install_sidecar: StallPhaseRecord,
    v8_seal_truncate_sync_wal: StallPhaseRecord,
    v8_seal_publish_sidecar: StallPhaseRecord,
    v8_seal_persist_sealed: StallPhaseRecord,
    v8_seal_install_successor: StallPhaseRecord,
    v8_seal_create_successor_wal: StallPhaseRecord,
    v8_seal_start_successor_workers: StallPhaseRecord,
    v8_seal_persist_new_memtable: StallPhaseRecord,
    v8_seal_total: StallPhaseRecord,
    pitr_archive_total: StallPhaseRecord,
    flush_wait_state_lock: StallPhaseRecord,
    flush_wait_flush_lock: StallPhaseRecord,
    flush_build_sst: StallPhaseRecord,
    flush_manifest_and_publish: StallPhaseRecord,
    flush_total: StallPhaseRecord,
    flush_hash_sst: StallPhaseRecord,
    flush_encode_sst: StallPhaseRecord,
    flush_sync_sst: StallPhaseRecord,
    flush_build_trailer: StallPhaseRecord,
    flush_backfill_cache: StallPhaseRecord,
    flush_drop_memtable: StallPhaseRecord,
    flush_pitr_reclaim: StallPhaseRecord,
    archive_read_source: StallPhaseRecord,
    archive_verify_objects: StallPhaseRecord,
    archive_stage_and_sync: StallPhaseRecord,
    pitr_sync_archive_under_barrier: StallPhaseRecord,
    pitr_archive_lock_wait: StallPhaseRecord,
    admission_stopped_in_progress_ms: f64,
    rotation_events: Vec<RotationEventRecord>,
    lock_holder_stats: Vec<LockHolderStatRecord>,
    lock_events: Vec<LockEventRecord>,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::RotationFlushStallSnapshot> for RotationFlushStallRecord {
    fn from(s: kv_engine_wrapper::RotationFlushStallSnapshot) -> Self {
        Self {
            pitr_barrier_lock_wait: s.pitr_barrier_lock_wait.into(),
            pitr_admission_stopped: s.pitr_admission_stopped.into(),
            pitr_stop_admission_capture: s.pitr_stop_admission_capture.into(),
            pitr_reconcile_before_seal: s.pitr_reconcile_before_seal.into(),
            v8_seal_sync_wal: s.v8_seal_sync_wal.into(),
            v8_seal_persist_active_boundary: s.v8_seal_persist_active_boundary.into(),
            v8_seal_wait_segments_lock: s.v8_seal_wait_segments_lock.into(),
            v8_seal_wait_state_lock: s.v8_seal_wait_state_lock.into(),
            v8_seal_wait_active_memtable_lock: s.v8_seal_wait_active_memtable_lock.into(),
            v8_seal_prepare: s.v8_seal_prepare.into(),
            v8_seal_read_and_hash: s.v8_seal_read_and_hash.into(),
            v8_seal_stage_sidecar: s.v8_seal_stage_sidecar.into(),
            v8_seal_persist_started: s.v8_seal_persist_started.into(),
            v8_seal_install_sidecar: s.v8_seal_install_sidecar.into(),
            v8_seal_truncate_sync_wal: s.v8_seal_truncate_sync_wal.into(),
            v8_seal_publish_sidecar: s.v8_seal_publish_sidecar.into(),
            v8_seal_persist_sealed: s.v8_seal_persist_sealed.into(),
            v8_seal_install_successor: s.v8_seal_install_successor.into(),
            v8_seal_create_successor_wal: s.v8_seal_create_successor_wal.into(),
            v8_seal_start_successor_workers: s.v8_seal_start_successor_workers.into(),
            v8_seal_persist_new_memtable: s.v8_seal_persist_new_memtable.into(),
            v8_seal_total: s.v8_seal_total.into(),
            pitr_archive_total: s.pitr_archive_total.into(),
            flush_wait_state_lock: s.flush_wait_state_lock.into(),
            flush_wait_flush_lock: s.flush_wait_flush_lock.into(),
            flush_build_sst: s.flush_build_sst.into(),
            flush_manifest_and_publish: s.flush_manifest_and_publish.into(),
            flush_total: s.flush_total.into(),
            flush_hash_sst: s.flush_hash_sst.into(),
            flush_encode_sst: s.flush_encode_sst.into(),
            flush_sync_sst: s.flush_sync_sst.into(),
            flush_build_trailer: s.flush_build_trailer.into(),
            flush_backfill_cache: s.flush_backfill_cache.into(),
            flush_drop_memtable: s.flush_drop_memtable.into(),
            flush_pitr_reclaim: s.flush_pitr_reclaim.into(),
            archive_read_source: s.archive_read_source.into(),
            archive_verify_objects: s.archive_verify_objects.into(),
            archive_stage_and_sync: s.archive_stage_and_sync.into(),
            pitr_sync_archive_under_barrier: s.pitr_sync_archive_under_barrier.into(),
            pitr_archive_lock_wait: s.pitr_archive_lock_wait.into(),
            admission_stopped_in_progress_ms: s.admission_stopped_in_progress_ns as f64 / 1e6,
            rotation_events: s.rotation_events.into_iter().map(Into::into).collect(),
            lock_holder_stats: s.lock_holder_stats.into_iter().map(Into::into).collect(),
            lock_events: s.lock_events.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Clone, Serialize)]
struct MixedWalResultRecord {
    point_threads: usize,
    batch_threads: usize,
    batch_size: usize,
    point_ops: u64,
    point_ops_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    point_latency: Option<LatencyRecord>,
    batch_requests: u64,
    batch_entries: u64,
    batch_requests_per_sec: f64,
    batch_entries_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    batch_latency: Option<LatencyRecord>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct WalSyncObservationRecord {
    captured_target: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    decision_ticket_start: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sync_decision_monotonic_ns: Option<u64>,
    written_frontier_start: u64,
    written_frontier_end: u64,
    admitted_ticket_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    frames_ready_prefix_tickets: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_complete_prefix_tickets: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_hol_blocker_ticket: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_hol_blocker_frames_ready: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_hol_blocker_digest_folded: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_hol_blocker_data_write_elapsed_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    durability_ready_prefix_tickets: Option<u64>,
    v8_preparation_reserved_bytes: u64,
    next_ticket_present: bool,
    next_ticket_frames_ready: bool,
    next_ticket_digest_folded: bool,
    next_ticket_data_complete: bool,
    next_ticket_data_write_elapsed_ns: Option<u64>,
    write_sqes_submitted: u64,
    write_cqes_completed: u64,
    groups_completed: u64,
    groups_covered: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    tickets_covered: Option<u64>,
    frontier_write_ns: u64,
    fdatasync_ns: u64,
    durability_io_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_completion_to_frontier_start_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    coalescing_budget_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    coalescing_waited: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    coalescing_wait_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ready_tickets_before_coalescing: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ready_tickets_after_coalescing: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ready_tickets_gained_during_coalescing: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    admitted_tickets_before_coalescing: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    admitted_tickets_after_coalescing: Option<u64>,
    duration_ns: u64,
    succeeded: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalPipelineRecord {
    commit_groups: u64,
    commit_solo_groups: u64,
    commit_buffers: u64,
    commit_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_group_sizes: Option<WalWorkerGroupSizesRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_data_submit_order: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_point_direct_frame_enabled: Option<bool>,
    v8_point_direct_frame_encoded_count: u64,
    retire_durable_fast_path_count: u64,
    retire_durable_pinned_fallback_count: u64,
    retire_owner_batch_count: u64,
    retire_owner_batch_len_hist: [u64; 8],
    retire_extracted_spills: u64,
    retire_batch_ops_spills: u64,
    retire_extracted_grows: u64,
    retire_batch_ops_grows: u64,
    retire_items_spills: u64,
    retire_pinned_fallback: u64,
    retire_owner_switches: u64,
    retire_ledger_entries: u64,
    merged_digest_frames_ready_count: u64,
    ordered_single_frame_submit_count: u64,
    fallback_out_of_order_count: u64,
    fallback_pending_nonempty_count: u64,
    fallback_frontier_gap_count: u64,
    fallback_packing_count: u64,
    fallback_multi_frame_count: u64,
    v8_data_group_size_1_count: u64,
    v8_data_group_size_2_count: u64,
    v8_data_group_size_3_4_count: u64,
    v8_data_group_size_5_8_count: u64,
    v8_data_group_size_9_16_count: u64,
    v8_data_group_size_17_plus_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_hol_diagnostics_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_completion_timeline: Option<WalV8CompletionTimelineRunRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completion_handoff_timeline: Option<WalCompletionHandoffTimelineRunRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_durability_diagnostics: Option<WalV8DurabilityDiagnosticsRunRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_cpu_attribution: Option<WalCpuAttributionRunRecord>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    producer_stage_probe: Option<kv_engine_wrapper::mem_table::ProducerStageProbeSnapshot>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    v8_placement_gate_diagnostics: Option<kv_engine::wal::WalV8PlacementGateDiagnostics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mvcc_publication_diagnostics: Option<MvccPublicationDiagnosticsRunRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_order_trace: Option<CommitOrderTraceRunRecord>,
    v8_data_submit_hol_episodes: u64,
    v8_data_submit_hol_wait_ns: u64,
    v8_data_submit_hol_successor_ticket_wait_ns: u64,
    v8_data_submit_hol_max_successors: u64,
    v8_digest_order_hol_tickets: u64,
    v8_digest_order_hol_wait_ns: u64,
    v8_data_completion_hol_tickets: u64,
    v8_data_completion_hol_wait_ns: u64,
    cqe_count: u64,
    inflight_groups_max: u64,
    v8_ticket_window_full_wait_requests: u64,
    v8_ticket_window_full_wait_count: u64,
    v8_ticket_window_full_wait_ns: u64,
    #[cfg(feature = "bench")]
    v8_credit_grant_batches: u64,
    #[cfg(feature = "bench")]
    v8_credit_grants: u64,
    #[cfg(feature = "bench")]
    v8_credit_grant_batch_max: u64,
    #[cfg(feature = "bench")]
    v8_credit_unclaimed_sum: u64,
    #[cfg(feature = "bench")]
    v8_credit_unclaimed_max: u64,
    #[cfg(feature = "bench")]
    v8_credit_grant_to_poll_ns: u64,
    #[cfg(feature = "bench")]
    v8_credit_grant_polls: u64,
    #[cfg(feature = "bench")]
    v8_credit_tickets_sampled_sum: u64,
    #[cfg(feature = "bench")]
    v8_inflight_histogram: [u64; 11],
    v8_inflight_tickets_max: u64,
    v8_inflight_tickets_event_sampled_occupancy_sum: u64,
    v8_inflight_tickets_event_sampled_occupancy_samples: u64,
    outstanding_write_sqes_max: u64,
    sync_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    sync_groups_total: Option<u64>,
    worker_completion_notification_cycles: u64,
    worker_finished_groups_per_cycle_histogram: [u64; 6],
    worker_completion_cycles: u64,
    worker_completion_cqes: u64,
    worker_completion_finished_groups: u64,
    worker_completion_permit_releases: u64,
    worker_group_slot_waits: u64,
    worker_eventfd_notifications: u64,
    worker_eventfd_writes: u64,
    preallocation_ns: u64,
    fdatasync_ns: u64,
    wal_sync_wait_ns: u64,
    frontier_writes: u64,
    frontier_bytes: u64,
    frontier_write_ns: u64,
    v8_data_write_call_ns: u64,
    sync_coalesce_wait_calls: u64,
    sync_coalesce_wait_ns: u64,
    memtable_insert_ns: u64,
    wal_file_length_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sync_observations: Option<Vec<WalSyncObservationRecord>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_io_start: Option<WalIoDiagnosticsRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_io_end: Option<WalIoDiagnosticsRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wal_io_stable: Option<bool>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_cpu_ns_per: Option<kv_engine_wrapper::wal::worker_cpu::CpuPerUnit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native_preparation_wait_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native_preparation_wait_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native_async_credit_wait_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native_async_credit_wait_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    async_point_blocking_batch_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    async_point_blocking_point_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    async_point_native_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    blocking_executor: Option<BlockingExecutorRecord>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_critical_path: Option<kv_engine::wal::WalWorkerCriticalPathSummary>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    durability_cycle_trace: Option<WalV8DurabilityCycleTraceSummary>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    extent_pending_diagnostics: Option<WalV8ExtentPendingDiagnosticsRecord>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    sequencer_attribution_counters: Option<WalV8SequencerAttributionCountersRecord>,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    sequencer_handoff_trace:
        Option<kv_engine_wrapper::wal::mutex_diagnostics::SequencerHandoffSnapshot>,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8SequencerAttributionCountersRecord {
    seq_diag_outer_only: bool,
    seq_hit_rate_diag_enabled: bool,
    point_buf_prealloc_hit_count: u64,
    point_buf_prealloc_permit_exhausted_count: u64,
    point_buf_prealloc_ineligible_count: u64,
    in_lock_data_buf_alloc_count: u64,
    in_lock_data_buf_prealloc_used_count: u64,
    extent_policy_fast_path_hit_count: u64,
    extent_policy_slow_path_lookahead_count: u64,
    extent_policy_slow_path_fallocate_only_count: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8ExtentPendingDiagnosticsRecord {
    entered_count: u64,
    lock_contended_count: u64,
    background_wait_count: u64,
    wake_count: u64,
    bg_failure_wake_count: u64,
    timer_fallback_count: u64,
    bg_pending_to_ready: WalV8DurabilityCycleStageSummary,
    bg_pending_to_ready_dropped_samples: u64,
    bg_ready_to_retry: WalV8DurabilityCycleStageSummary,
    bg_ready_to_retry_dropped_samples: u64,
    lock_wait_to_retry: WalV8DurabilityCycleStageSummary,
    lock_wait_to_retry_dropped_samples: u64,
    synchronous_extent_prepare_count: u64,
    synchronous_extent_prepare_ns: u64,
    synchronous_extent_prepare_max_ns: u64,
    credit_transfer_wait_calls: u64,
    credit_transfer_wait_yields: u64,
    credit_transfer_wait_ns: u64,
    detached_slack_wait_calls: u64,
    detached_slack_wait_yields: u64,
    detached_slack_wait_ns: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8DurabilityCycleStageSummary {
    count: usize,
    mean_ns: f64,
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
    max_ns: u64,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8SlowestRequestCorrelation {
    segment_incarnation: String,
    ticket: u64,
    wait_ns: u64,
    cycle_id: u64,
    prev_cycle_id: Option<u64>,
    t7_to_t8_ns: u64,
    cycle_head_ticket_inputs_ready_to_observed_ready_ns: Option<u64>,
    cycle_t1_observed_to_t2_ns: Option<u64>,
    cycle_t1_to_t2_attribution_overflow: bool,
    cycle_wait_prev_cycle_from_head_ticket_inputs_ready_ns: Option<u64>,
    cycle_wait_prev_cycle_observed_ns: Option<u64>,
    cycle_wait_coalesce_ns: Option<u64>,
    cycle_wait_coordinator_retry_ns: Option<u64>,
    cycle_extent_prepare_ns: u64,
    cycle_wait_t1_to_t2_residual_ns: Option<u64>,
    cycle_t3_to_t4_ns: Option<u64>,
    cycle_t4_to_t5_ns: Option<u64>,
    cycle_t5_to_t6_ns: Option<u64>,
    cycle_t6_to_t7_ns: Option<u64>,
    prev_cycle_t5_to_t6_ns: Option<u64>,
    prev_cycle_t6_to_t7_ns: Option<u64>,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8DurabilityCycleTraceSummary {
    cycle_count: usize,
    dropped_cycles: u64,
    invalid_cycle_order_count: usize,
    t1_to_t2_attribution_overflow_count: usize,
    missing_t0_cycle_count: usize,
    missing_head_ticket_inputs_ready_cycle_count: usize,
    missing_t1_observed_ready_cycle_count: usize,
    total_observed_client_waits: u64,
    client_sample_every: u64,
    slow_wait_threshold_ns: u64,
    slow_client_wait_count: u64,
    client_resume_count: usize,
    dropped_client_resumes: u64,
    matched_client_resumes: usize,
    valid_trace_matched_client_resumes: usize,
    matched_invalid_cycle_client_resumes: usize,
    unmatched_client_resumes: usize,
    invalid_client_resume_order_count: usize,
    match_ratio: f64,
    valid_trace_match_ratio: f64,
    drivers: Vec<String>,
    t0_first_to_t1_observed: WalV8DurabilityCycleStageSummary,
    t0_last_to_t1_observed: WalV8DurabilityCycleStageSummary,
    head_ticket_inputs_ready_to_observed_ready: WalV8DurabilityCycleStageSummary,
    t1_observed_to_t2: WalV8DurabilityCycleStageSummary,
    wait_prev_cycle_from_head_ticket_inputs_ready: WalV8DurabilityCycleStageSummary,
    wait_prev_cycle_observed: WalV8DurabilityCycleStageSummary,
    prev_cycle_overlap_from_t0: WalV8DurabilityCycleStageSummary,
    wait_coalesce: WalV8DurabilityCycleStageSummary,
    wait_coordinator_retry: WalV8DurabilityCycleStageSummary,
    extent_prepare: WalV8DurabilityCycleStageSummary,
    wait_t1_to_t2_residual: WalV8DurabilityCycleStageSummary,
    t2_to_t3: WalV8DurabilityCycleStageSummary,
    t3_to_t4: WalV8DurabilityCycleStageSummary,
    t4_to_t5: WalV8DurabilityCycleStageSummary,
    t5_to_t6: WalV8DurabilityCycleStageSummary,
    t6_to_t7: WalV8DurabilityCycleStageSummary,
    t7_to_t8: WalV8DurabilityCycleStageSummary,
    prev_t7_to_t3: WalV8DurabilityCycleStageSummary,
    slowest_recorded_wal_waits_sort_by: String,
    slowest_recorded_wal_waits: Vec<WalV8SlowestRequestCorrelation>,
    fsync_cqe_backlog_samples: u64,
    ready_tickets_at_fsync_cqe_mean: f64,
    inflight_data_at_fsync_cqe_mean: f64,
    /// Percentage of post-FSYNC CQE-batch samples with `ready_tickets == 0 && inflight_data_sqes
    /// == 0` (absence of a contiguous ready prefix and in-flight DATA SQEs; does not rule out
    /// out-of-order completed DATA blocked by a predecessor ticket, admitted-but-unsubmitted DATA,
    /// or queued worker commands).
    empty_queue_on_fsync_cqe_pct: f64,
    frontier_overlap: WalV8DurabilityCycleStageSummary,
    fsync_turn_wait: WalV8DurabilityCycleStageSummary,
    pre_sched_unattributed_wait: WalV8DurabilityCycleStageSummary,
    overlapped_cycle_count: usize,
    /// Percentage of active durability-window time (`ring.len >= 1`) during which the
    /// ring was full (`ring.len == window_size`), not percentage of total benchmark wall time.
    window_full_pct: f64,
    max_unretired_cycles: u64,
    max_inflight_fsyncs: u64,
    dual_fsync_cycle_ratio: f64,
    max_submitted_inflight_fsyncs: u64,
    dual_fsync_inflight_ns: u64,
    dual_fsync_cycle_count: u64,
    completed_wait_predecessor_ns: u64,
    fsync_completion_count: u64,
    fsync_completion_batch_count: u64,
    retired_cycle_count: u64,
}

#[cfg(feature = "bench")]
fn summarize_ns_samples(mut values: Vec<u64>) -> WalV8DurabilityCycleStageSummary {
    if values.is_empty() {
        return WalV8DurabilityCycleStageSummary::default();
    }
    values.sort_unstable();
    let count = values.len();
    let sum: u128 = values.iter().map(|&v| u128::from(v)).sum();
    let pct = |num: usize, den: usize| -> u64 {
        let idx = ((count - 1) * num) / den;
        values[idx]
    };
    WalV8DurabilityCycleStageSummary {
        count,
        mean_ns: sum as f64 / count as f64,
        p50_ns: pct(50, 100),
        p95_ns: pct(95, 100),
        p99_ns: pct(99, 100),
        max_ns: values[count - 1],
    }
}

#[cfg(feature = "bench")]
fn hex_incarnation(inc: [u8; 16]) -> String {
    let mut out = String::with_capacity(32);
    for byte in inc {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(feature = "bench")]
fn summarize_wal_v8_durability_cycle_trace(
    cycles: Vec<kv_engine::mem_table::WalV8DurabilityCycleRecord>,
    dropped_cycles: u64,
    resumes: Vec<kv_engine::mem_table::WalV8ClientRequestRecord>,
    dropped_client_resumes: u64,
    total_observed_client_waits: u64,
    slow_client_wait_count: u64,
    client_sample_every: u64,
) -> WalV8DurabilityCycleTraceSummary {
    use std::collections::{BTreeSet, HashMap};

    let mut drivers_set = BTreeSet::new();
    let mut invalid_cycle_order_count = 0usize;
    let mut t1_to_t2_attribution_overflow_count = 0usize;
    let mut missing_t0_cycle_count = 0usize;
    let mut missing_head_ticket_inputs_ready_cycle_count = 0usize;
    let mut missing_t1_observed_ready_cycle_count = 0usize;
    let mut cycle_valid = vec![false; cycles.len()];
    let mut t0_first_to_t1_observed = Vec::new();
    let mut t0_last_to_t1_observed = Vec::new();
    let mut head_ticket_inputs_ready_to_observed_ready = Vec::new();
    let mut t1_observed_to_t2 = Vec::new();
    let mut wait_prev_cycle_from_head_ticket_inputs_ready = Vec::new();
    let mut wait_prev_cycle_observed = Vec::with_capacity(cycles.len());
    let mut prev_cycle_overlap_from_t0 = Vec::with_capacity(cycles.len());
    let mut wait_coalesce = Vec::with_capacity(cycles.len());
    let mut wait_coordinator_retry = Vec::with_capacity(cycles.len());
    let mut extent_prepare = Vec::with_capacity(cycles.len());
    let mut wait_t1_to_t2_residual = Vec::with_capacity(cycles.len());
    let mut t2_to_t3 = Vec::with_capacity(cycles.len());
    let mut t3_to_t4 = Vec::with_capacity(cycles.len());
    let mut t4_to_t5 = Vec::with_capacity(cycles.len());
    let mut t5_to_t6 = Vec::with_capacity(cycles.len());
    let mut t6_to_t7 = Vec::with_capacity(cycles.len());
    let mut prev_t7_to_t3 = Vec::new();
    let mut frontier_overlap = Vec::with_capacity(cycles.len());
    let mut fsync_turn_wait = Vec::with_capacity(cycles.len());
    let mut pre_sched_unattributed_wait = Vec::with_capacity(cycles.len());
    let mut overlapped_cycle_count = 0usize;

    let mut by_incarnation: HashMap<[u8; 16], Vec<usize>> = HashMap::new();
    for (idx, c) in cycles.iter().enumerate() {
        drivers_set.insert(
            match c.driver {
                kv_engine::mem_table::WalV8DurabilityDriverKind::Segment => "segment",
                kv_engine::mem_table::WalV8DurabilityDriverKind::WorkerLocal => "worker_local",
            }
            .to_string(),
        );
        by_incarnation
            .entry(c.segment_incarnation)
            .or_default()
            .push(idx);

        if c.t0_first_data_cqe_observed_ns.is_none() || c.t0_last_data_cqe_observed_ns.is_none() {
            missing_t0_cycle_count += 1;
        }
        if c.head_ticket_inputs_ready_ns.is_none() {
            missing_head_ticket_inputs_ready_cycle_count += 1;
        }
        if c.t1_observed_ready_ns.is_none() {
            missing_t1_observed_ready_cycle_count += 1;
        }

        let (Some(t2), Some(t3), Some(t4), Some(t5), Some(t6)) = (
            c.t2_group_selected_ns,
            c.t3_frontier_submitted_ns,
            c.t4_frontier_cqe_observed_ns,
            c.t5_fsync_submitted_ns,
            c.t6_fsync_cqe_observed_ns,
        ) else {
            invalid_cycle_order_count += 1;
            continue;
        };
        let t0_order_ok = match (
            c.t0_first_data_cqe_observed_ns,
            c.t0_last_data_cqe_observed_ns,
        ) {
            (Some(first), Some(last)) => first <= last,
            _ => true,
        };
        let t1_inputs_order_ok = match (c.head_ticket_inputs_ready_ns, c.t1_observed_ready_ns) {
            (Some(t1_in), Some(t1_obs)) => t1_in <= t1_obs,
            (Some(t1_in), None) => t1_in <= t2,
            _ => true,
        };
        let t1_order_ok = c.t1_observed_ready_ns.is_none_or(|t1| t1 <= t2);
        let stage_order_ok =
            t2 <= t3 && t3 <= t4 && t4 <= t5 && t5 <= t6 && t6 <= c.t7_durable_published_ns;
        if !t0_order_ok || !t1_inputs_order_ok || !t1_order_ok || !stage_order_ok {
            invalid_cycle_order_count += 1;
            continue;
        }
        cycle_valid[idx] = true;

        if let (Some(t0_first), Some(t1_obs)) =
            (c.t0_first_data_cqe_observed_ns, c.t1_observed_ready_ns)
            && let Some(delta) = t1_obs.checked_sub(t0_first)
        {
            t0_first_to_t1_observed.push(delta);
        }
        if let (Some(t0_last), Some(t1_obs)) =
            (c.t0_last_data_cqe_observed_ns, c.t1_observed_ready_ns)
            && let Some(delta) = t1_obs.checked_sub(t0_last)
        {
            t0_last_to_t1_observed.push(delta);
        }
        if let (Some(t1_in), Some(t1_obs)) = (c.head_ticket_inputs_ready_ns, c.t1_observed_ready_ns)
        {
            head_ticket_inputs_ready_to_observed_ready.push(t1_obs - t1_in);
        }
        if let Some(t1_obs) = c.t1_observed_ready_ns {
            t1_observed_to_t2.push(t2 - t1_obs);
        }
        if let Some(wait_inputs) = c.wait_prev_cycle_from_head_ticket_inputs_ready_ns {
            wait_prev_cycle_from_head_ticket_inputs_ready.push(wait_inputs);
        }
        prev_cycle_overlap_from_t0.push(c.prev_cycle_overlap_from_t0_ns);
        extent_prepare.push(c.extent_prepare_ns);
        if c.t1_to_t2_attribution_overflow {
            t1_to_t2_attribution_overflow_count += 1;
        } else {
            wait_prev_cycle_observed.push(c.wait_prev_cycle_observed_ns);
            pre_sched_unattributed_wait.push(c.pre_sched_unattributed_wait_ns);
            wait_coalesce.push(c.wait_coalesce_ns);
            wait_coordinator_retry.push(c.wait_coordinator_retry_ns);
            wait_t1_to_t2_residual.push(c.wait_t1_to_t2_residual_ns);
        }
        t2_to_t3.push(t3 - t2);
        t3_to_t4.push(t4 - t3);
        t4_to_t5.push(t5 - t4);
        t5_to_t6.push(t6 - t5);
        t6_to_t7.push(c.t7_durable_published_ns - t6);
        if let Some(gap) = c.prev_t7_to_t3_ns {
            prev_t7_to_t3.push(gap);
        }
        frontier_overlap.push(c.frontier_overlap_ns);
        fsync_turn_wait.push(c.fsync_turn_wait_ns);
        if c.frontier_overlap_ns > 0 {
            overlapped_cycle_count += 1;
        }
    }
    for indices in by_incarnation.values_mut() {
        indices.sort_by_key(|&idx| cycles[idx].ticket_start);
    }

    let mut matched_client_resumes = 0usize;
    let mut valid_trace_matched_client_resumes = 0usize;
    let mut matched_invalid_cycle_client_resumes = 0usize;
    let mut unmatched_client_resumes = 0usize;
    let mut invalid_client_resume_order_count = 0usize;
    let mut t7_to_t8 = Vec::new();
    let mut correlated = Vec::new();

    for req in &resumes {
        let Some(indices) = by_incarnation.get(&req.segment_incarnation) else {
            unmatched_client_resumes += 1;
            continue;
        };
        let pos = indices.partition_point(|&idx| cycles[idx].ticket_end <= req.ticket);
        let Some(&cycle_idx) = indices.get(pos) else {
            unmatched_client_resumes += 1;
            continue;
        };
        let cycle = &cycles[cycle_idx];
        if req.ticket < cycle.ticket_start || req.ticket >= cycle.ticket_end {
            unmatched_client_resumes += 1;
            continue;
        }
        matched_client_resumes += 1;
        if !cycle_valid[cycle_idx] {
            matched_invalid_cycle_client_resumes += 1;
            continue;
        }
        let Some(t7_to_t8_ns) = req
            .t8_client_resumed_ns
            .checked_sub(cycle.t7_durable_published_ns)
        else {
            invalid_client_resume_order_count += 1;
            continue;
        };
        valid_trace_matched_client_resumes += 1;
        t7_to_t8.push(t7_to_t8_ns);
        let prev_cycle = pos.checked_sub(1).and_then(|p| {
            let prev_idx = indices[p];
            let candidate = &cycles[prev_idx];
            (cycle_valid[prev_idx] && candidate.ticket_end == cycle.ticket_start)
                .then_some(candidate)
        });
        correlated.push(WalV8SlowestRequestCorrelation {
            segment_incarnation: hex_incarnation(req.segment_incarnation),
            ticket: req.ticket,
            wait_ns: req.wait_ns,
            cycle_id: cycle.cycle_id,
            prev_cycle_id: prev_cycle.map(|p| p.cycle_id),
            t7_to_t8_ns,
            cycle_head_ticket_inputs_ready_to_observed_ready_ns: match (
                cycle.head_ticket_inputs_ready_ns,
                cycle.t1_observed_ready_ns,
            ) {
                (Some(t1_in), Some(t1_obs)) => t1_obs.checked_sub(t1_in),
                _ => None,
            },
            cycle_t1_observed_to_t2_ns: match (
                cycle.t1_observed_ready_ns,
                cycle.t2_group_selected_ns,
            ) {
                (Some(t1_obs), Some(t2)) => t2.checked_sub(t1_obs),
                _ => None,
            },
            cycle_t1_to_t2_attribution_overflow: cycle.t1_to_t2_attribution_overflow,
            cycle_wait_prev_cycle_from_head_ticket_inputs_ready_ns: cycle
                .wait_prev_cycle_from_head_ticket_inputs_ready_ns,
            cycle_wait_prev_cycle_observed_ns: (!cycle.t1_to_t2_attribution_overflow)
                .then_some(cycle.wait_prev_cycle_observed_ns),
            cycle_wait_coalesce_ns: (!cycle.t1_to_t2_attribution_overflow)
                .then_some(cycle.wait_coalesce_ns),
            cycle_wait_coordinator_retry_ns: (!cycle.t1_to_t2_attribution_overflow)
                .then_some(cycle.wait_coordinator_retry_ns),
            cycle_extent_prepare_ns: cycle.extent_prepare_ns,
            cycle_wait_t1_to_t2_residual_ns: (!cycle.t1_to_t2_attribution_overflow)
                .then_some(cycle.wait_t1_to_t2_residual_ns),
            cycle_t3_to_t4_ns: match (
                cycle.t3_frontier_submitted_ns,
                cycle.t4_frontier_cqe_observed_ns,
            ) {
                (Some(t3), Some(t4)) => t4.checked_sub(t3),
                _ => None,
            },
            cycle_t4_to_t5_ns: match (
                cycle.t4_frontier_cqe_observed_ns,
                cycle.t5_fsync_submitted_ns,
            ) {
                (Some(t4), Some(t5)) => t5.checked_sub(t4),
                _ => None,
            },
            cycle_t5_to_t6_ns: match (cycle.t5_fsync_submitted_ns, cycle.t6_fsync_cqe_observed_ns) {
                (Some(t5), Some(t6)) => t6.checked_sub(t5),
                _ => None,
            },
            cycle_t6_to_t7_ns: cycle
                .t6_fsync_cqe_observed_ns
                .and_then(|t6| cycle.t7_durable_published_ns.checked_sub(t6)),
            prev_cycle_t5_to_t6_ns: prev_cycle.and_then(|p| {
                match (p.t5_fsync_submitted_ns, p.t6_fsync_cqe_observed_ns) {
                    (Some(t5), Some(t6)) => t6.checked_sub(t5),
                    _ => None,
                }
            }),
            prev_cycle_t6_to_t7_ns: prev_cycle.and_then(|p| {
                p.t6_fsync_cqe_observed_ns
                    .and_then(|t6| p.t7_durable_published_ns.checked_sub(t6))
            }),
        });
    }

    correlated.sort_by(|a, b| {
        b.wait_ns
            .cmp(&a.wait_ns)
            .then_with(|| b.ticket.cmp(&a.ticket))
    });
    let tail_count = correlated.len().div_ceil(100).min(50);
    correlated.truncate(tail_count);
    let match_ratio = if resumes.is_empty() {
        1.0
    } else {
        matched_client_resumes as f64 / resumes.len() as f64
    };
    let valid_trace_match_ratio = if resumes.is_empty() {
        1.0
    } else {
        valid_trace_matched_client_resumes as f64 / resumes.len() as f64
    };

    WalV8DurabilityCycleTraceSummary {
        cycle_count: cycles.len(),
        dropped_cycles,
        invalid_cycle_order_count,
        t1_to_t2_attribution_overflow_count,
        missing_t0_cycle_count,
        missing_head_ticket_inputs_ready_cycle_count,
        missing_t1_observed_ready_cycle_count,
        total_observed_client_waits,
        client_sample_every,
        slow_wait_threshold_ns: kv_engine::mem_table::WAL_V8_CLIENT_SLOW_WAIT_THRESHOLD_NS,
        slow_client_wait_count,
        client_resume_count: resumes.len(),
        dropped_client_resumes,
        matched_client_resumes,
        valid_trace_matched_client_resumes,
        matched_invalid_cycle_client_resumes,
        unmatched_client_resumes,
        invalid_client_resume_order_count,
        match_ratio,
        valid_trace_match_ratio,
        drivers: drivers_set.into_iter().collect(),
        t0_first_to_t1_observed: summarize_ns_samples(t0_first_to_t1_observed),
        t0_last_to_t1_observed: summarize_ns_samples(t0_last_to_t1_observed),
        head_ticket_inputs_ready_to_observed_ready: summarize_ns_samples(
            head_ticket_inputs_ready_to_observed_ready,
        ),
        t1_observed_to_t2: summarize_ns_samples(t1_observed_to_t2),
        wait_prev_cycle_from_head_ticket_inputs_ready: summarize_ns_samples(
            wait_prev_cycle_from_head_ticket_inputs_ready,
        ),
        wait_prev_cycle_observed: summarize_ns_samples(wait_prev_cycle_observed),
        prev_cycle_overlap_from_t0: summarize_ns_samples(prev_cycle_overlap_from_t0),
        wait_coalesce: summarize_ns_samples(wait_coalesce),
        wait_coordinator_retry: summarize_ns_samples(wait_coordinator_retry),
        extent_prepare: summarize_ns_samples(extent_prepare),
        wait_t1_to_t2_residual: summarize_ns_samples(wait_t1_to_t2_residual),
        t2_to_t3: summarize_ns_samples(t2_to_t3),
        t3_to_t4: summarize_ns_samples(t3_to_t4),
        t4_to_t5: summarize_ns_samples(t4_to_t5),
        t5_to_t6: summarize_ns_samples(t5_to_t6),
        t6_to_t7: summarize_ns_samples(t6_to_t7),
        t7_to_t8: summarize_ns_samples(t7_to_t8),
        prev_t7_to_t3: summarize_ns_samples(prev_t7_to_t3),
        slowest_recorded_wal_waits_sort_by: "wal_wait_ns_desc".to_string(),
        slowest_recorded_wal_waits: correlated,
        fsync_cqe_backlog_samples: 0,
        ready_tickets_at_fsync_cqe_mean: 0.0,
        inflight_data_at_fsync_cqe_mean: 0.0,
        empty_queue_on_fsync_cqe_pct: 0.0,
        frontier_overlap: summarize_ns_samples(frontier_overlap),
        fsync_turn_wait: summarize_ns_samples(fsync_turn_wait),
        pre_sched_unattributed_wait: summarize_ns_samples(pre_sched_unattributed_wait),
        overlapped_cycle_count,
        window_full_pct: 0.0,
        max_unretired_cycles: 0,
        max_inflight_fsyncs: 0,
        dual_fsync_cycle_ratio: 0.0,
        max_submitted_inflight_fsyncs: 0,
        dual_fsync_inflight_ns: 0,
        dual_fsync_cycle_count: 0,
        completed_wait_predecessor_ns: 0,
        fsync_completion_count: 0,
        fsync_completion_batch_count: 0,
        retired_cycle_count: 0,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct BlockingExecutorRecord {
    max_blocking: usize,
    peak_active: usize,
    acquisitions: u64,
    avg_active_on_acquire: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalWorkerGroupSizesRecord {
    one_ticket: u64,
    two_tickets: u64,
    three_to_four_tickets: u64,
    five_to_eight_tickets: u64,
    nine_or_more_tickets: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8CompletionTimelineRunRecord {
    sample_every: u64,
    dropped_samples: u64,
    samples: Vec<WalV8CompletionTimelineRecord>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalCompletionHandoffTimelineRunRecord {
    sample_every: u64,
    dropped_samples: u64,
    samples: Vec<WalCompletionHandoffTimelineRecord>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct WalCompletionHandoffTimelineRecord {
    group_id: u64,
    ticket_start: u64,
    ticket_end: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_tid: Option<u64>,
    request_id: u64,
    request_start: u64,
    request_end: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    sampled_ticket: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    frame_ready_monotonic_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sqe_submitted_monotonic_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cqe_observed_monotonic_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_complete_published_monotonic_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    frame_ready_to_submit_request_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    submit_request_to_worker_queue_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_queue_to_worker_accept_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_accept_to_sqe_submit_ns: Option<u64>,
    submit_to_cqe_observed_ns: u64,
    cqe_observed_to_group_finished_ns: u64,
    group_finished_to_result_send_start_ns: u64,
    result_send_start_to_receiver_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    receiver_to_data_complete_publish_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_complete_prefix_end_before: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_complete_prefix_end_after: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hol_blocker_ticket: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    publication_phases: Option<WalCompletionPublicationPhasesRecord>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct WalCompletionPublicationPhasesRecord {
    v7_durability_state_lock_wait_wall_ns: Option<u64>,
    v7_durability_state_lock_wait_cpu_ns: Option<u64>,
    v8_coordinator_state_lock_wait_wall_ns: Option<u64>,
    v8_coordinator_state_lock_wait_cpu_ns: Option<u64>,
    v7_group_registration_wall_ns: Option<u64>,
    v7_group_registration_cpu_ns: Option<u64>,
    v8_ticket_lookup_wall_ns: Option<u64>,
    v8_ticket_lookup_cpu_ns: Option<u64>,
    v8_ticket_lookup_entries_scanned: Option<u64>,
    v8_ticket_validation_wall_ns: Option<u64>,
    v8_ticket_validation_cpu_ns: Option<u64>,
    v8_data_complete_mark_wall_ns: Option<u64>,
    v8_data_complete_mark_cpu_ns: Option<u64>,
    v7_written_frontier_advance_wall_ns: Option<u64>,
    v7_written_frontier_advance_cpu_ns: Option<u64>,
    v8_prefix_diagnostic_wall_ns: Option<u64>,
    v8_prefix_diagnostic_cpu_ns: Option<u64>,
    v8_notification_wall_ns: Option<u64>,
    v8_notification_cpu_ns: Option<u64>,
    v8_notification_calls: Option<u64>,
    v7_durability_state_lock_hold_wall_ns: Option<u64>,
    v7_durability_state_lock_hold_cpu_ns: Option<u64>,
    v8_coordinator_state_lock_hold_wall_ns: Option<u64>,
    v8_coordinator_state_lock_hold_cpu_ns: Option<u64>,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::WalCompletionPublicationPhases>
    for WalCompletionPublicationPhasesRecord
{
    fn from(phases: kv_engine_wrapper::mem_table::WalCompletionPublicationPhases) -> Self {
        Self {
            v7_durability_state_lock_wait_wall_ns: phases.v7_durability_state_lock_wait_wall_ns,
            v7_durability_state_lock_wait_cpu_ns: phases.v7_durability_state_lock_wait_cpu_ns,
            v8_coordinator_state_lock_wait_wall_ns: phases.v8_coordinator_state_lock_wait_wall_ns,
            v8_coordinator_state_lock_wait_cpu_ns: phases.v8_coordinator_state_lock_wait_cpu_ns,
            v7_group_registration_wall_ns: phases.v7_group_registration_wall_ns,
            v7_group_registration_cpu_ns: phases.v7_group_registration_cpu_ns,
            v8_ticket_lookup_wall_ns: phases.v8_ticket_lookup_wall_ns,
            v8_ticket_lookup_cpu_ns: phases.v8_ticket_lookup_cpu_ns,
            v8_ticket_lookup_entries_scanned: phases.v8_ticket_lookup_entries_scanned,
            v8_ticket_validation_wall_ns: phases.v8_ticket_validation_wall_ns,
            v8_ticket_validation_cpu_ns: phases.v8_ticket_validation_cpu_ns,
            v8_data_complete_mark_wall_ns: phases.v8_data_complete_mark_wall_ns,
            v8_data_complete_mark_cpu_ns: phases.v8_data_complete_mark_cpu_ns,
            v7_written_frontier_advance_wall_ns: phases.v7_written_frontier_advance_wall_ns,
            v7_written_frontier_advance_cpu_ns: phases.v7_written_frontier_advance_cpu_ns,
            v8_prefix_diagnostic_wall_ns: phases.v8_prefix_diagnostic_wall_ns,
            v8_prefix_diagnostic_cpu_ns: phases.v8_prefix_diagnostic_cpu_ns,
            v8_notification_wall_ns: phases.v8_notification_wall_ns,
            v8_notification_cpu_ns: phases.v8_notification_cpu_ns,
            v8_notification_calls: phases.v8_notification_calls,
            v7_durability_state_lock_hold_wall_ns: phases.v7_durability_state_lock_hold_wall_ns,
            v7_durability_state_lock_hold_cpu_ns: phases.v7_durability_state_lock_hold_cpu_ns,
            v8_coordinator_state_lock_hold_wall_ns: phases.v8_coordinator_state_lock_hold_wall_ns,
            v8_coordinator_state_lock_hold_cpu_ns: phases.v8_coordinator_state_lock_hold_cpu_ns,
        }
    }
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::WalCompletionHandoffObservation>
    for WalCompletionHandoffTimelineRecord
{
    fn from(observation: kv_engine_wrapper::mem_table::WalCompletionHandoffObservation) -> Self {
        Self {
            group_id: observation.group_id,
            ticket_start: observation.ticket_start,
            ticket_end: observation.ticket_end,
            worker_tid: observation.worker_tid,
            request_id: observation.request_id,
            request_start: observation.request_start,
            request_end: observation.request_end,
            sampled_ticket: observation.sampled_ticket,
            frame_ready_monotonic_ns: observation.frame_ready_monotonic_ns,
            sqe_submitted_monotonic_ns: observation.sqe_submitted_monotonic_ns,
            cqe_observed_monotonic_ns: observation.cqe_observed_monotonic_ns,
            data_complete_published_monotonic_ns: observation.data_complete_published_monotonic_ns,
            frame_ready_to_submit_request_ns: observation.frame_ready_to_submit_request_ns,
            submit_request_to_worker_queue_ns: observation.submit_request_to_worker_queue_ns,
            worker_queue_to_worker_accept_ns: observation.worker_queue_to_worker_accept_ns,
            worker_accept_to_sqe_submit_ns: observation.worker_accept_to_sqe_submit_ns,
            submit_to_cqe_observed_ns: observation.submit_to_cqe_observed_ns,
            cqe_observed_to_group_finished_ns: observation.cqe_observed_to_group_finished_ns,
            group_finished_to_result_send_start_ns: observation
                .group_finished_to_result_send_start_ns,
            result_send_start_to_receiver_ns: observation.result_send_start_to_receiver_ns,
            receiver_to_data_complete_publish_ns: observation.receiver_to_data_complete_publish_ns,
            data_complete_prefix_end_before: observation.data_complete_prefix_end_before,
            data_complete_prefix_end_after: observation.data_complete_prefix_end_after,
            hol_blocker_ticket: observation.hol_blocker_ticket,
            publication_phases: observation.publication_phases.map(Into::into),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct WalV8CompletionTimelineRecord {
    group_id: u64,
    ticket_start: u64,
    ticket_end: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_tid: Option<u64>,
    request_id: u64,
    request_start: u64,
    request_end: u64,
    submit_to_cqe_observed_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    cqe_observed_monotonic_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    group_finished_monotonic_ns: Option<u64>,
    cqe_observed_to_group_finished_ns: u64,
    group_finished_to_result_send_start_ns: u64,
    result_send_start_to_reaper_recv_ns: u64,
    reaper_recv_to_data_complete_publish_ns: u64,
    data_complete_lock_wait_wall_ns: u64,
    data_complete_lock_wait_cpu_ns: u64,
    data_complete_lock_hold_wall_ns: u64,
    data_complete_lock_hold_cpu_ns: u64,
    data_complete_prefix_end_before: u64,
    data_complete_prefix_end_after: u64,
    hol_blocker_ticket: Option<u64>,
    hol_blocker_frames_ready: Option<bool>,
    hol_blocker_digest_folded: Option<bool>,
    hol_blocker_data_write_elapsed_ns: Option<u64>,
    reaper_recv_to_prefix_ready_ns: u64,
    prefix_ready_to_durable_ns: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8DurabilityDiagnosticsRunRecord {
    sample_every: u64,
    driver_attempts: u64,
    empty_driver_attempts: u64,
    advance_attempts: u64,
    completed_advances: u64,
    sampled_advances: u64,
    dropped_samples: u64,
    waiter_allocations: u64,
    waiter_reuses: u64,
    registry_occupancy_sum: u64,
    registry_spilled_registrations: u64,
    targeted_publish_cycles: u64,
    targeted_publish_wakeups: u64,
    handoff_wakeups: u64,
    handoff_covered_wakeups: u64,
    poison_wakeups: u64,
    close_wakeups: u64,
    publish_notify_all_count: u64,
    publish_notify_skipped_count: u64,
    driver_drop_notify_all_count: u64,
    driver_drop_notify_one_count: u64,
    durability_acquire_calls: u64,
    already_durable_returns: u64,
    immediate_driver_elections: u64,
    followers_entered: u64,
    follower_wait_returns: u64,
    follower_covered_returns: u64,
    follower_driver_handoffs: u64,
    follower_rewaits: u64,
    entry_cpu_samples: u64,
    entry_cpu_ns: u64,
    phases: Vec<WalV8DurabilityPhaseRecord>,
    follower_wait_dropped_samples: u64,
    follower_waits: Vec<WalV8FollowerWaitRecord>,
    ack_dropped_samples: u64,
    ack_samples: Vec<WalV8AckRecord>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalCpuAttributionRunRecord {
    sample_every: u64,
    operations_seen: u64,
    selected_producer_samples: u64,
    dropped_producer_samples: u64,
    dropped_thread_samples: u64,
    thread_cpu_time_supported: bool,
    producer_samples: Vec<kv_engine_wrapper::mem_table::WalCpuAttributionObservation>,
    thread_samples: Vec<kv_engine_wrapper::mem_table::WalCpuThreadObservation>,
    data_submit_calls_seen: u64,
    data_submit_selected_samples: u64,
    data_submit_recorded_samples: usize,
    data_submit_dropped_samples: u64,
    data_submit_samples: Vec<(&'static str, std::collections::BTreeMap<&'static str, u64>)>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct WalV8AckRecord {
    ticket: u64,
    durable_publish_to_wal_return_ns: u64,
    wal_return_to_memtable_start_ns: u64,
    memtable_publish_wall_ns: u64,
    mvcc_publish_commit_ts_ns: u64,
    wal_return_to_put_return_ns: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
struct AsyncMvccPublicationCountersRecord {
    calls: u64,
    fast_path_already_published: u64,
    fast_path_in_order: u64,
    slow_path_entries: u64,
    lock_acquisitions: u64,
    repeat_lock_acquisitions: u64,
    notification_waits: u64,
    /// Counts ineffective logical notifications observed upon re-checking under
    /// `self.publication` (not OS thread wakeups).
    spurious_wakeups: u64,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mvcc::AsyncMvccPublicationCounters>
    for AsyncMvccPublicationCountersRecord
{
    fn from(counters: kv_engine_wrapper::mvcc::AsyncMvccPublicationCounters) -> Self {
        Self {
            calls: counters.calls,
            fast_path_already_published: counters.fast_path_already_published,
            fast_path_in_order: counters.fast_path_in_order,
            slow_path_entries: counters.slow_path_entries,
            lock_acquisitions: counters.lock_acquisitions,
            repeat_lock_acquisitions: counters.repeat_lock_acquisitions,
            notification_waits: counters.notification_waits,
            spurious_wakeups: counters.spurious_wakeups,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct MvccPublicationDiagnosticsRunRecord {
    sample_every: u64,
    selected_samples: u64,
    dropped_samples: u64,
    thread_cpu_time_supported: bool,
    samples: Vec<MvccPublicationRecord>,
    async_counters: AsyncMvccPublicationCountersRecord,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct MvccPublicationRecord {
    sample_sequence: u64,
    commit_ts: u64,
    next_to_publish_at_entry: u64,
    distance_at_entry: i64,
    next_to_publish_at_decision: u64,
    distance_at_decision: i64,
    path: &'static str,
    frontier_timestamps_advanced: u64,
    waited_for_predecessor: bool,
    publication_lock_acquisitions: u64,
    publication_lock_wait_wall_ns: u64,
    publication_lock_wait_cpu_ns: u64,
    spin_limit: u32,
    spin_iterations: u32,
    spin_exit: &'static str,
    condvar_wait_calls: u64,
    condvar_returns: u64,
    condvar_frontier_advanced_returns: u64,
    condvar_timeout_returns: u64,
    condvar_wait_wall_ns: u64,
    condvar_wait_cpu_ns: u64,
    total_wall_ns: u64,
    total_thread_cpu_ns: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct CommitOrderTraceRunRecord {
    limit: u64,
    selected_records: u64,
    dropped_records: u64,
    dropped_frontier_events: u64,
    incomplete_records: u64,
    records: Vec<CommitOrderTraceRecord>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct CommitOrderTraceRecord {
    commit_ts: u64,
    wal_ticket: Option<u64>,
    frontier_ticket_end: Option<u64>,
    timestamp_reserved: Option<CommitOrderTraceEventRecord>,
    wal_ticket_admitted: Option<CommitOrderTraceEventRecord>,
    durable_frontier_published: Option<CommitOrderTraceEventRecord>,
    wal_return: Option<CommitOrderTraceEventRecord>,
    memtable_publish_complete: Option<CommitOrderTraceEventRecord>,
    mvcc_publication_entry: Option<CommitOrderTraceEventRecord>,
    mvcc_publication_complete: Option<CommitOrderTraceEventRecord>,
    put_return: Option<CommitOrderTraceEventRecord>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct CommitOrderTraceEventRecord {
    sequence: u64,
    monotonic_ns: u64,
    thread_id: u64,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mvcc::MvccPublicationObservation> for MvccPublicationRecord {
    fn from(observation: kv_engine_wrapper::mvcc::MvccPublicationObservation) -> Self {
        let path = match observation.path {
            kv_engine_wrapper::mvcc::MvccPublicationPath::Unclassified => "unclassified",
            kv_engine_wrapper::mvcc::MvccPublicationPath::Poisoned => "poisoned",
            kv_engine_wrapper::mvcc::MvccPublicationPath::AlreadyPublished => "already_published",
            kv_engine_wrapper::mvcc::MvccPublicationPath::InOrder => "in_order",
            kv_engine_wrapper::mvcc::MvccPublicationPath::OutOfOrder => "out_of_order",
        };

        Self {
            sample_sequence: observation.sample_sequence,
            commit_ts: observation.commit_ts,
            next_to_publish_at_entry: observation.next_to_publish_at_entry,
            distance_at_entry: observation.distance_at_entry,
            next_to_publish_at_decision: observation.next_to_publish_at_decision,
            distance_at_decision: observation.distance_at_decision,
            path,
            frontier_timestamps_advanced: observation.frontier_timestamps_advanced,
            waited_for_predecessor: observation.waited_for_predecessor,
            publication_lock_acquisitions: observation.publication_lock_acquisitions,
            publication_lock_wait_wall_ns: observation.publication_lock_wait_wall_ns,
            publication_lock_wait_cpu_ns: observation.publication_lock_wait_cpu_ns,
            spin_limit: observation.spin_limit,
            spin_iterations: observation.spin_iterations,
            spin_exit: match observation.spin_exit {
                kv_engine_wrapper::mvcc::MvccPublicationSpinExit::NotRequired => "not_required",
                kv_engine_wrapper::mvcc::MvccPublicationSpinExit::FrontierAdvanced => {
                    "frontier_advanced"
                }
                kv_engine_wrapper::mvcc::MvccPublicationSpinExit::BudgetExhausted => {
                    "budget_exhausted"
                }
            },
            condvar_wait_calls: observation.condvar_wait_calls,
            condvar_returns: observation.condvar_returns,
            condvar_frontier_advanced_returns: observation.condvar_frontier_advanced_returns,
            condvar_timeout_returns: observation.condvar_timeout_returns,
            condvar_wait_wall_ns: observation.condvar_wait_wall_ns,
            condvar_wait_cpu_ns: observation.condvar_wait_cpu_ns,
            total_wall_ns: observation.total_wall_ns,
            total_thread_cpu_ns: observation.total_thread_cpu_ns,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct WalV8DurabilityPhaseRecord {
    sample_id: u64,
    driver_attempt_sequence: u64,
    advance_sequence: u64,
    ticket_start: u64,
    ticket_end: u64,
    tickets_covered: u64,
    driver_wall_ns: u64,
    driver_cpu_ns: u64,
    frontier_lock_wait_ns: u64,
    coalescing_wall_ns: u64,
    coalescing_cpu_ns: u64,
    coalescing_active_wall_ns: Option<u64>,
    coalescing_active_cpu_ns: Option<u64>,
    coalescing_wait_breakdown_available: bool,
    coalescing_budget_us: Option<u64>,
    coalescing_progress_wait_wall_ns: Option<u64>,
    coalescing_progress_wait_cpu_ns: Option<u64>,
    coalescing_completion_drain_wall_ns: Option<u64>,
    coalescing_completion_drain_cpu_ns: Option<u64>,
    coalescing_coordinator_lock_wait_wall_ns: Option<u64>,
    coalescing_coordinator_lock_wait_cpu_ns: Option<u64>,
    coalescing_coordinator_lock_hold_wall_ns: Option<u64>,
    coalescing_coordinator_lock_hold_cpu_ns: Option<u64>,
    coalescing_completion_apply_wall_ns: Option<u64>,
    coalescing_completion_apply_cpu_ns: Option<u64>,
    coalescing_digest_fold_wall_ns: Option<u64>,
    coalescing_digest_fold_cpu_ns: Option<u64>,
    coalescing_cursor_advance_wall_ns: Option<u64>,
    coalescing_cursor_advance_cpu_ns: Option<u64>,
    coalescing_iterations: Option<u64>,
    coalescing_ready_tickets_gained: Option<u64>,
    coalescing_state_lock_wait_wall_ns: u64,
    coalescing_state_lock_wait_cpu_ns: u64,
    coalescing_condvar_wait_wall_ns: u64,
    coalescing_condvar_wait_cpu_ns: u64,
    coalescing_condvar_wait_count: u64,
    coalescing_condvar_reacquire_count: u64,
    coalescing_condvar_non_timeout_returns: u64,
    coalescing_condvar_prefix_growth_returns: u64,
    coalescing_condvar_generation_changed_returns: u64,
    coalescing_condvar_timeout_returns: u64,
    coalescing_loop_check_count: u64,
    preparation_wall_ns: u64,
    preparation_cpu_ns: u64,
    frontier_write_wall_ns: u64,
    frontier_write_cpu_ns: u64,
    fdatasync_wall_ns: u64,
    fdatasync_cpu_ns: u64,
    resource_retire_before_publish_wall_ns: u64,
    resource_retire_before_publish_cpu_ns: u64,
    resource_retire_before_publish_lock_wait_wall_ns: u64,
    resource_retire_before_publish_lock_wait_cpu_ns: u64,
    resource_retire_before_publish_lock_hold_wall_ns: u64,
    resource_retire_before_publish_lock_hold_cpu_ns: u64,
    resource_retire_before_publish_tickets: u64,
    resource_retire_before_publish_collect_cpu_ns: u64,
    resource_retire_before_publish_remove_cpu_ns: u64,
    resource_retire_before_publish_release_cpu_ns: u64,
    resource_retire_before_publish_finish_cpu_ns: u64,
    resource_retire_before_publish_batched_point_credits: bool,
    resource_retire_before_publish_point_prefix_detached: bool,
    resource_retire_after_publish_wall_ns: u64,
    resource_retire_after_publish_cpu_ns: u64,
    resource_retire_after_publish_lock_wait_wall_ns: u64,
    resource_retire_after_publish_lock_wait_cpu_ns: u64,
    resource_retire_after_publish_lock_hold_wall_ns: u64,
    resource_retire_after_publish_lock_hold_cpu_ns: u64,
    resource_retire_after_publish_tickets: u64,
    resource_retire_after_publish_collect_cpu_ns: u64,
    resource_retire_after_publish_remove_cpu_ns: u64,
    resource_retire_after_publish_finish_cpu_ns: u64,
    coordinator_publish_lock_wait_ns: u64,
    coordinator_publish_lock_wait_cpu_ns: u64,
    coordinator_publish_wall_ns: u64,
    coordinator_publish_cpu_ns: u64,
    notify_all_wall_ns: u64,
    followers_waiting_at_publish: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
struct WalV8FollowerWaitRecord {
    sample_id: u64,
    requested_ticket_end: u64,
    durable_ticket_end_on_resume: u64,
    coordinator_lock_wait_ns: u64,
    coordinator_lock_wait_cpu_ns: u64,
    total_wait_wall_ns: u64,
    total_wait_cpu_ns: u64,
    condvar_wait_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    notify_to_resume_ns: Option<u64>,
    followers_woken_by_last_notify: u64,
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::WalV8CompletionTimelineObservation>
    for WalV8CompletionTimelineRecord
{
    fn from(observation: kv_engine_wrapper::mem_table::WalV8CompletionTimelineObservation) -> Self {
        Self {
            group_id: observation.group_id,
            ticket_start: observation.ticket_start,
            ticket_end: observation.ticket_end,
            worker_tid: observation.worker_tid,
            request_id: observation.request_id,
            request_start: observation.request_start,
            request_end: observation.request_end,
            submit_to_cqe_observed_ns: observation.submit_to_cqe_observed_ns,
            cqe_observed_monotonic_ns: observation.cqe_observed_monotonic_ns,
            group_finished_monotonic_ns: observation.group_finished_monotonic_ns,
            cqe_observed_to_group_finished_ns: observation.cqe_observed_to_group_finished_ns,
            group_finished_to_result_send_start_ns: observation
                .group_finished_to_result_send_start_ns,
            result_send_start_to_reaper_recv_ns: observation.result_send_start_to_reaper_recv_ns,
            reaper_recv_to_data_complete_publish_ns: observation
                .reaper_recv_to_data_complete_publish_ns,
            data_complete_lock_wait_wall_ns: observation.data_complete_lock_wait_wall_ns,
            data_complete_lock_wait_cpu_ns: observation.data_complete_lock_wait_cpu_ns,
            data_complete_lock_hold_wall_ns: observation.data_complete_lock_hold_wall_ns,
            data_complete_lock_hold_cpu_ns: observation.data_complete_lock_hold_cpu_ns,
            data_complete_prefix_end_before: observation.data_complete_prefix_end_before,
            data_complete_prefix_end_after: observation.data_complete_prefix_end_after,
            hol_blocker_ticket: observation.hol_blocker_ticket,
            hol_blocker_frames_ready: observation.hol_blocker_frames_ready,
            hol_blocker_digest_folded: observation.hol_blocker_digest_folded,
            hol_blocker_data_write_elapsed_ns: observation.hol_blocker_data_write_elapsed_ns,
            reaper_recv_to_prefix_ready_ns: observation.reaper_recv_to_prefix_ready_ns,
            prefix_ready_to_durable_ns: observation.prefix_ready_to_durable_ns,
        }
    }
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::WalV8DurabilityPhaseObservation>
    for WalV8DurabilityPhaseRecord
{
    fn from(observation: kv_engine_wrapper::mem_table::WalV8DurabilityPhaseObservation) -> Self {
        Self {
            sample_id: observation.sample_id,
            driver_attempt_sequence: observation.driver_attempt_sequence,
            advance_sequence: observation.advance_sequence,
            ticket_start: observation.ticket_start,
            ticket_end: observation.ticket_end,
            tickets_covered: observation.tickets_covered,
            driver_wall_ns: observation.driver_wall_ns,
            driver_cpu_ns: observation.driver_cpu_ns,
            frontier_lock_wait_ns: observation.frontier_lock_wait_ns,
            coalescing_wall_ns: observation.coalescing_wall_ns,
            coalescing_cpu_ns: observation.coalescing_cpu_ns,
            coalescing_active_wall_ns: observation.coalescing_active_wall_ns,
            coalescing_active_cpu_ns: observation.coalescing_active_cpu_ns,
            coalescing_wait_breakdown_available: observation.coalescing_wait_breakdown_available,
            coalescing_budget_us: observation.coalescing_budget_us,
            coalescing_progress_wait_wall_ns: observation.coalescing_progress_wait_wall_ns,
            coalescing_progress_wait_cpu_ns: observation.coalescing_progress_wait_cpu_ns,
            coalescing_completion_drain_wall_ns: observation.coalescing_completion_drain_wall_ns,
            coalescing_completion_drain_cpu_ns: observation.coalescing_completion_drain_cpu_ns,
            coalescing_coordinator_lock_wait_wall_ns: observation
                .coalescing_coordinator_lock_wait_wall_ns,
            coalescing_coordinator_lock_wait_cpu_ns: observation
                .coalescing_coordinator_lock_wait_cpu_ns,
            coalescing_coordinator_lock_hold_wall_ns: observation
                .coalescing_coordinator_lock_hold_wall_ns,
            coalescing_coordinator_lock_hold_cpu_ns: observation
                .coalescing_coordinator_lock_hold_cpu_ns,
            coalescing_completion_apply_wall_ns: observation.coalescing_completion_apply_wall_ns,
            coalescing_completion_apply_cpu_ns: observation.coalescing_completion_apply_cpu_ns,
            coalescing_digest_fold_wall_ns: observation.coalescing_digest_fold_wall_ns,
            coalescing_digest_fold_cpu_ns: observation.coalescing_digest_fold_cpu_ns,
            coalescing_cursor_advance_wall_ns: observation.coalescing_cursor_advance_wall_ns,
            coalescing_cursor_advance_cpu_ns: observation.coalescing_cursor_advance_cpu_ns,
            coalescing_iterations: observation.coalescing_iterations,
            coalescing_ready_tickets_gained: observation.coalescing_ready_tickets_gained,
            coalescing_state_lock_wait_wall_ns: observation.coalescing_state_lock_wait_wall_ns,
            coalescing_state_lock_wait_cpu_ns: observation.coalescing_state_lock_wait_cpu_ns,
            coalescing_condvar_wait_wall_ns: observation.coalescing_condvar_wait_wall_ns,
            coalescing_condvar_wait_cpu_ns: observation.coalescing_condvar_wait_cpu_ns,
            coalescing_condvar_wait_count: observation.coalescing_condvar_wait_count,
            coalescing_condvar_reacquire_count: observation.coalescing_condvar_reacquire_count,
            coalescing_condvar_non_timeout_returns: observation
                .coalescing_condvar_non_timeout_returns,
            coalescing_condvar_prefix_growth_returns: observation
                .coalescing_condvar_prefix_growth_returns,
            coalescing_condvar_generation_changed_returns: observation
                .coalescing_condvar_generation_changed_returns,
            coalescing_condvar_timeout_returns: observation.coalescing_condvar_timeout_returns,
            coalescing_loop_check_count: observation.coalescing_loop_check_count,
            preparation_wall_ns: observation.preparation_wall_ns,
            preparation_cpu_ns: observation.preparation_cpu_ns,
            frontier_write_wall_ns: observation.frontier_write_wall_ns,
            frontier_write_cpu_ns: observation.frontier_write_cpu_ns,
            fdatasync_wall_ns: observation.fdatasync_wall_ns,
            fdatasync_cpu_ns: observation.fdatasync_cpu_ns,
            resource_retire_before_publish_wall_ns: observation
                .resource_retire_before_publish_wall_ns,
            resource_retire_before_publish_cpu_ns: observation
                .resource_retire_before_publish_cpu_ns,
            resource_retire_before_publish_lock_wait_wall_ns: observation
                .resource_retire_before_publish_lock_wait_wall_ns,
            resource_retire_before_publish_lock_wait_cpu_ns: observation
                .resource_retire_before_publish_lock_wait_cpu_ns,
            resource_retire_before_publish_lock_hold_wall_ns: observation
                .resource_retire_before_publish_lock_hold_wall_ns,
            resource_retire_before_publish_lock_hold_cpu_ns: observation
                .resource_retire_before_publish_lock_hold_cpu_ns,
            resource_retire_before_publish_tickets: observation
                .resource_retire_before_publish_tickets,
            resource_retire_before_publish_collect_cpu_ns: observation
                .resource_retire_before_publish_collect_cpu_ns,
            resource_retire_before_publish_remove_cpu_ns: observation
                .resource_retire_before_publish_remove_cpu_ns,
            resource_retire_before_publish_release_cpu_ns: observation
                .resource_retire_before_publish_release_cpu_ns,
            resource_retire_before_publish_finish_cpu_ns: observation
                .resource_retire_before_publish_finish_cpu_ns,
            resource_retire_before_publish_batched_point_credits: observation
                .resource_retire_before_publish_batched_point_credits,
            resource_retire_before_publish_point_prefix_detached: observation
                .resource_retire_before_publish_point_prefix_detached,
            resource_retire_after_publish_wall_ns: observation
                .resource_retire_after_publish_wall_ns,
            resource_retire_after_publish_cpu_ns: observation.resource_retire_after_publish_cpu_ns,
            resource_retire_after_publish_lock_wait_wall_ns: observation
                .resource_retire_after_publish_lock_wait_wall_ns,
            resource_retire_after_publish_lock_wait_cpu_ns: observation
                .resource_retire_after_publish_lock_wait_cpu_ns,
            resource_retire_after_publish_lock_hold_wall_ns: observation
                .resource_retire_after_publish_lock_hold_wall_ns,
            resource_retire_after_publish_lock_hold_cpu_ns: observation
                .resource_retire_after_publish_lock_hold_cpu_ns,
            resource_retire_after_publish_tickets: observation
                .resource_retire_after_publish_tickets,
            resource_retire_after_publish_collect_cpu_ns: observation
                .resource_retire_after_publish_collect_cpu_ns,
            resource_retire_after_publish_remove_cpu_ns: observation
                .resource_retire_after_publish_remove_cpu_ns,
            resource_retire_after_publish_finish_cpu_ns: observation
                .resource_retire_after_publish_finish_cpu_ns,
            coordinator_publish_lock_wait_ns: observation.coordinator_publish_lock_wait_ns,
            coordinator_publish_lock_wait_cpu_ns: observation.coordinator_publish_lock_wait_cpu_ns,
            coordinator_publish_wall_ns: observation.coordinator_publish_wall_ns,
            coordinator_publish_cpu_ns: observation.coordinator_publish_cpu_ns,
            notify_all_wall_ns: observation.notify_all_wall_ns,
            followers_waiting_at_publish: observation.followers_waiting_at_publish,
        }
    }
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::WalV8FollowerWaitObservation> for WalV8FollowerWaitRecord {
    fn from(observation: kv_engine_wrapper::mem_table::WalV8FollowerWaitObservation) -> Self {
        Self {
            sample_id: observation.sample_id,
            requested_ticket_end: observation.requested_ticket_end,
            durable_ticket_end_on_resume: observation.durable_ticket_end_on_resume,
            coordinator_lock_wait_ns: observation.coordinator_lock_wait_ns,
            coordinator_lock_wait_cpu_ns: observation.coordinator_lock_wait_cpu_ns,
            total_wait_wall_ns: observation.total_wait_wall_ns,
            total_wait_cpu_ns: observation.total_wait_cpu_ns,
            condvar_wait_count: observation.condvar_wait_count,
            notify_to_resume_ns: observation.notify_to_resume_ns,
            followers_woken_by_last_notify: observation.followers_woken_by_last_notify,
        }
    }
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::WalV8AckObservation> for WalV8AckRecord {
    fn from(observation: kv_engine_wrapper::mem_table::WalV8AckObservation) -> Self {
        Self {
            ticket: observation.ticket,
            durable_publish_to_wal_return_ns: observation.durable_publish_to_wal_return_ns,
            wal_return_to_memtable_start_ns: observation.wal_return_to_memtable_start_ns,
            memtable_publish_wall_ns: observation.memtable_publish_wall_ns,
            mvcc_publish_commit_ts_ns: observation.mvcc_publish_commit_ts_ns,
            wal_return_to_put_return_ns: observation.wal_return_to_put_return_ns,
        }
    }
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::CommitOrderTraceEvent> for CommitOrderTraceEventRecord {
    fn from(event: kv_engine_wrapper::mem_table::CommitOrderTraceEvent) -> Self {
        Self {
            sequence: event.sequence,
            monotonic_ns: event.monotonic_ns,
            thread_id: event.thread_id,
        }
    }
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::CommitOrderTraceObservation> for CommitOrderTraceRecord {
    fn from(observation: kv_engine_wrapper::mem_table::CommitOrderTraceObservation) -> Self {
        Self {
            commit_ts: observation.commit_ts,
            wal_ticket: observation.wal_ticket,
            frontier_ticket_end: observation.frontier_ticket_end,
            timestamp_reserved: observation.timestamp_reserved.map(Into::into),
            wal_ticket_admitted: observation.wal_ticket_admitted.map(Into::into),
            durable_frontier_published: observation.durable_frontier_published.map(Into::into),
            wal_return: observation.wal_return.map(Into::into),
            memtable_publish_complete: observation.memtable_publish_complete.map(Into::into),
            mvcc_publication_entry: observation.mvcc_publication_entry.map(Into::into),
            mvcc_publication_complete: observation.mvcc_publication_complete.map(Into::into),
            put_return: observation.put_return.map(Into::into),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalIoHandleRecord {
    o_direct: Option<bool>,
    device: u64,
    inode: u64,
}

#[cfg(feature = "bench")]
impl From<WalIoHandleMetadata> for WalIoHandleRecord {
    fn from(metadata: WalIoHandleMetadata) -> Self {
        Self {
            o_direct: metadata.o_direct,
            device: metadata.device,
            inode: metadata.inode,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalIoDiagnosticsRecord {
    data: WalIoHandleRecord,
    frontier: WalIoHandleRecord,
    sync: WalIoHandleRecord,
    extent_preparation: Option<WalExtentPreparationRecord>,
    sliding_extent_preparation: Option<WalV8SlidingExtentPreparationRecord>,
    progress_ring_enabled: bool,
    progress_cursor_enabled: bool,
    cursor_direct_completion_enabled: bool,
    cursor_direct_completion_select_wake_enabled: bool,
    coalesce_ready_target: Option<usize>,
    coalesce_ready_target_hits: u64,
    coalesce_target_policy: String,
    coalesce_target_eligible_cycles: u64,
    coalesce_target_mixed_fallback_cycles: u64,
    coalesce_target_initial_hits: u64,
    coalesce_target_after_wake_hits: u64,
    cursor_singleton_submission_enabled: bool,
    admission_cursor_publish_fast_path_enabled: bool,
    point_buffer_preallocation_enabled: bool,
    independent_ack_waiter_enabled: bool,
    dedicated_durability_driver_enabled: bool,
    worker_durability_enabled: bool,
    worker_coalesce_mode: String,
    worker_coordinator_retry_us: u64,
    worker_coordinator_retry_mode: String,
    worker_durability_state_mode: String,
    worker_fsync_mode: String,
    worker_fsync_sqe_count: u64,
    worker_linked_fsync_sqe_count: u64,
    worker_data_buffers_completed: u64,
    worker_data_sqes_submitted: u64,
    worker_data_cqes_completed: u64,
    worker_data_dsync_cqe_count: u64,
    worker_frontier_dsync_cqe_count: u64,
    worker_durability_completion_count: u64,
    worker_data_writev_max_iovecs: usize,
    worker_data_writev_coalesce_target: usize,
    worker_data_writev_coalesce_max_wait_us: u64,
    worker_data_writev_sqe_count: u64,
    worker_data_writev_buffers_coalesced: u64,
    #[cfg(feature = "bench")]
    worker_arrival: kv_engine_wrapper::wal::ArrivalDiagnostics,
    worker_writev_len_hist: [u64; 17],
    worker_ready_frames_at_submit_sum: u64,
    worker_ready_frames_at_submit_max: u64,
    worker_contiguous_ready_frames_sum: u64,
    worker_contiguous_ready_frames_max: u64,
    worker_admitted_not_ready_tickets_sum: u64,
    worker_admitted_not_ready_tickets_max: u64,
    worker_admitted_not_ready_nonzero_submits: u64,
    worker_submit_reason_max_iovecs: u64,
    worker_submit_reason_queue_empty: u64,
    worker_submit_reason_offset_gap: u64,
    worker_submit_reason_max_bytes: u64,
    worker_submit_reason_poisoned: u64,
    worker_submit_reason_writev_disabled: u64,
    worker_data_sqe_inflight_at_submit_sum: u64,
    worker_data_sqe_inflight_at_submit_max: u64,
    worker_data_sqe_inflight_zero_submits: u64,
    worker_writev_joint_defer_eligible_lt4_submits: u64,
    worker_writev_joint_defer_eligible_lt8_submits: u64,
    worker_writev_coalesce_decision_eligible_polls: u64,
    worker_writev_coalesce_defer_starts: u64,
    worker_writev_coalesce_release_target_met: u64,
    worker_writev_coalesce_release_deadline_expired: u64,
    worker_writev_coalesce_release_inflight_zero: u64,
    worker_writev_coalesce_release_no_admitted: u64,
    worker_writev_coalesce_release_flush_or_stop: u64,
    worker_writev_coalesce_wait_ns: u64,
    worker_durability_ready_drain_cap_hits: u64,
    worker_durability_ready_data_groups_drained: u64,
    worker_durability_ready_data_groups_deferred: u64,
    worker_packed_data_frames: u64,
    worker_packed_tickets: u64,
    worker_solo_deferred_data_frames: u64,
    worker_deferred_hol_blocked_polls: u64,
    worker_deferred_hol_blocked_wall_ns: u64,
    worker_deferred_extent_pending_stalls: u64,
    worker_deferred_extent_pending_wait_ns: u64,
    worker_deferred_extent_pending_fast_skips: u64,
    worker_deferred_allocator_busy_retries: u64,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_cpu: Option<kv_engine_wrapper::wal::worker_cpu::Snapshot>,
    worker_deferred_placement_cpu_ns: u64,
    worker_deferred_stamp_cpu_ns: u64,
    worker_packed_encode_cpu_ns: u64,
    worker_v8_header_flags: u16,
    worker_critical_path_enabled: bool,
    #[cfg(feature = "bench")]
    #[serde(skip)]
    worker_critical_path_snapshot:
        Option<std::sync::Arc<kv_engine::wal::WalWorkerCriticalPathSnapshot>>,
    dedicated_durability_diagnostics_enabled: bool,
    dedicated_durability_requests: u64,
    dedicated_durability_wake_signals: u64,
    dedicated_durability_coalesced_wakes: u64,
    dedicated_durability_advance_attempts: u64,
    caller_durability_driver_election_attempts: u64,
    point_buffer_preallocation_attempts: u64,
    point_buffer_preallocation_hits: u64,
    point_buffer_preallocation_fallbacks: u64,
    point_resource_retirement_mode: u8,
    point_resource_retirement_detached_prefixes: u64,
    point_resource_retirement_detached_tickets: u64,
    point_resource_retirement_batched_prefixes: u64,
    // Retired Stage B keys stay in benchmark JSON for archived-schema compatibility.
    point_resource_preclaim_enabled: bool,
    point_resource_preclaim_sum_cache_enabled: bool,
    point_resource_preclaim_after_buffer_enabled: bool,
    point_resource_preclaim_attempts: u64,
    point_resource_preclaim_granted: u64,
    point_resource_preclaim_promoted: u64,
    point_resource_preclaim_invalidated: u64,
    point_resource_preclaim_owner_trylock_busy: u64,
    point_resource_preclaim_owner_retired: u64,
    point_resource_preclaim_ledger_trylock_busy: u64,
    point_resource_preclaim_max_preclaims: u64,
    point_resource_preclaim_max_live: u64,
    point_resource_preclaim_logical_quota_rejected: u64,
    point_resource_preclaim_source_spool_quota_rejected: u64,
    point_resource_preclaim_buffer_quota_rejected: u64,
    point_resource_preclaim_seal_index_quota_rejected: u64,
    point_resource_preclaim_recovery_workspace_rejected: u64,
    point_resource_preclaim_arithmetic_rejected: u64,
    point_resource_preclaim_invalid_charge_rejected: u64,
    point_resource_preclaim_fallbacks: u64,
    point_resource_preclaim_revoked: u64,
    point_resource_preclaim_abandoned: u64,
    point_resource_preclaim_cpu_sample_every: u64,
    point_resource_preclaim_cpu_ns: u64,
    point_resource_preclaim_cpu_samples: u64,
    point_resource_preclaim_promotion_cpu_ns: u64,
    point_resource_preclaim_promotion_cpu_samples: u64,
    max_inflight_tickets: usize,
    ticket_window_full_wait_requests: u64,
    ticket_window_full_wait_count: u64,
    ticket_window_full_wait_ns: u64,
    max_inflight_tickets_observed: usize,
    #[cfg(feature = "bench")]
    #[serde(skip_serializing_if = "Option::is_none")]
    progress_diagnostics: Option<kv_engine::wal::WalV8ProgressDiagnostics>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct WalExtentPreparationRecord {
    mode: &'static str,
    start_offset: u64,
    end_offset: u64,
    allocated_bytes: u64,
    initialized_bytes: u64,
    elapsed_ns: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct WalV8SlidingExtentPreparationRecord {
    mode: &'static str,
    start_offset: u64,
    max_file_size: u64,
    window_bytes: u64,
    initialization_chunk_bytes: u64,
    prepared_end: u64,
    allocated_end: u64,
    fallocate_calls: u64,
    allocated_bytes: u64,
    initialization_chunks: u64,
    initialized_bytes: u64,
    elapsed_ns: u64,
    fallocate_elapsed_ns: u64,
    initialization_elapsed_ns: u64,
    wait_calls: u64,
    wait_ns: u64,
    lookahead_check_calls: u64,
    extent_policy_entries_scanned: u64,
    extent_policy_map_max_entries: u64,
    lookahead_worker_cpu_ns: u64,
    extent_policy_storage: &'static str,
    extent_policy_scan_diagnostics_enabled: bool,
}

#[cfg(feature = "bench")]
impl WalV8SlidingExtentPreparationRecord {
    fn same_configuration(&self, other: &Self) -> bool {
        self.mode == other.mode
            && self.start_offset == other.start_offset
            && self.max_file_size == other.max_file_size
            && self.window_bytes == other.window_bytes
            && self.initialization_chunk_bytes == other.initialization_chunk_bytes
            && self.extent_policy_storage == other.extent_policy_storage
            && self.extent_policy_scan_diagnostics_enabled
                == other.extent_policy_scan_diagnostics_enabled
    }
}

#[cfg(feature = "bench")]
impl From<WalExtentPreparationDiagnostics> for WalExtentPreparationRecord {
    fn from(diagnostics: WalExtentPreparationDiagnostics) -> Self {
        Self {
            mode: match diagnostics.mode {
                WalExtentPreparationMode::Fallocate => "fallocate",
                WalExtentPreparationMode::Initialize => "initialize",
                WalExtentPreparationMode::SlidingFallocate => "sliding-fallocate",
                WalExtentPreparationMode::SlidingLookaheadFallocate => {
                    "sliding-lookahead-fallocate"
                }
                WalExtentPreparationMode::SlidingInitialize => "sliding-initialize",
                WalExtentPreparationMode::SlidingLookahead => "sliding-lookahead",
                WalExtentPreparationMode::SlidingPointLookahead => "sliding-point-lookahead",
            },
            start_offset: diagnostics.start_offset,
            end_offset: diagnostics.end_offset,
            allocated_bytes: diagnostics.allocated_bytes,
            initialized_bytes: diagnostics.initialized_bytes,
            elapsed_ns: diagnostics.elapsed_ns,
        }
    }
}

#[cfg(feature = "bench")]
impl From<WalV8SlidingExtentPreparationDiagnostics> for WalV8SlidingExtentPreparationRecord {
    fn from(diagnostics: WalV8SlidingExtentPreparationDiagnostics) -> Self {
        Self {
            mode: match diagnostics.mode {
                WalExtentPreparationMode::Fallocate => "fallocate",
                WalExtentPreparationMode::Initialize => "initialize",
                WalExtentPreparationMode::SlidingFallocate => "sliding-fallocate",
                WalExtentPreparationMode::SlidingLookaheadFallocate => {
                    "sliding-lookahead-fallocate"
                }
                WalExtentPreparationMode::SlidingInitialize => "sliding-initialize",
                WalExtentPreparationMode::SlidingLookahead => "sliding-lookahead",
                WalExtentPreparationMode::SlidingPointLookahead => "sliding-point-lookahead",
            },
            start_offset: diagnostics.start_offset,
            max_file_size: diagnostics.max_file_size,
            window_bytes: diagnostics.window_bytes,
            initialization_chunk_bytes: diagnostics.initialization_chunk_bytes,
            prepared_end: diagnostics.prepared_end,
            allocated_end: diagnostics.allocated_end,
            fallocate_calls: diagnostics.fallocate_calls,
            allocated_bytes: diagnostics.allocated_bytes,
            initialization_chunks: diagnostics.initialization_chunks,
            initialized_bytes: diagnostics.initialized_bytes,
            elapsed_ns: diagnostics.elapsed_ns,
            fallocate_elapsed_ns: diagnostics.fallocate_elapsed_ns,
            initialization_elapsed_ns: diagnostics.initialization_elapsed_ns,
            wait_calls: diagnostics.wait_calls,
            wait_ns: diagnostics.wait_ns,
            lookahead_check_calls: diagnostics.lookahead_check_calls,
            extent_policy_entries_scanned: diagnostics.extent_policy_entries_scanned,
            extent_policy_map_max_entries: diagnostics.extent_policy_map_max_entries,
            lookahead_worker_cpu_ns: diagnostics.lookahead_worker_cpu_ns,
            extent_policy_storage: diagnostics.extent_policy_storage,
            extent_policy_scan_diagnostics_enabled: diagnostics
                .extent_policy_scan_diagnostics_enabled,
        }
    }
}

#[cfg(feature = "bench")]
impl From<WalIoDiagnostics> for WalIoDiagnosticsRecord {
    fn from(diagnostics: WalIoDiagnostics) -> Self {
        Self {
            data: diagnostics.data.into(),
            frontier: diagnostics.frontier.into(),
            sync: diagnostics.sync.into(),
            extent_preparation: diagnostics.extent_preparation.map(Into::into),
            sliding_extent_preparation: diagnostics.sliding_extent_preparation.map(Into::into),
            progress_ring_enabled: diagnostics.progress_ring_enabled,
            progress_cursor_enabled: diagnostics.progress_cursor_enabled,
            cursor_direct_completion_enabled: diagnostics.cursor_direct_completion_enabled,
            cursor_direct_completion_select_wake_enabled: diagnostics
                .cursor_direct_completion_select_wake_enabled,
            coalesce_ready_target: diagnostics.coalesce_ready_target,
            coalesce_ready_target_hits: diagnostics.coalesce_ready_target_hits,
            coalesce_target_policy: diagnostics.coalesce_target_policy.to_string(),
            coalesce_target_eligible_cycles: diagnostics.coalesce_target_eligible_cycles,
            coalesce_target_mixed_fallback_cycles: diagnostics
                .coalesce_target_mixed_fallback_cycles,
            coalesce_target_initial_hits: diagnostics.coalesce_target_initial_hits,
            coalesce_target_after_wake_hits: diagnostics.coalesce_target_after_wake_hits,
            cursor_singleton_submission_enabled: diagnostics.cursor_singleton_submission_enabled,
            admission_cursor_publish_fast_path_enabled: diagnostics
                .admission_cursor_publish_fast_path_enabled,
            point_buffer_preallocation_enabled: diagnostics.point_buffer_preallocation_enabled,
            independent_ack_waiter_enabled: diagnostics.independent_ack_waiter_enabled,
            dedicated_durability_driver_enabled: diagnostics.dedicated_durability_driver_enabled,
            worker_durability_enabled: diagnostics.worker_durability_enabled,
            worker_coalesce_mode: diagnostics.worker_coalesce_mode.to_string(),
            worker_coordinator_retry_us: diagnostics.worker_coordinator_retry_us,
            worker_coordinator_retry_mode: diagnostics.worker_coordinator_retry_mode.to_string(),
            worker_durability_state_mode: diagnostics.worker_durability_state_mode.to_string(),
            worker_fsync_mode: diagnostics.worker_fsync_mode.to_string(),
            worker_fsync_sqe_count: diagnostics.worker_fsync_sqe_count,
            worker_linked_fsync_sqe_count: diagnostics.worker_linked_fsync_sqe_count,
            worker_data_buffers_completed: diagnostics.worker_data_buffers_completed,
            worker_data_sqes_submitted: diagnostics.worker_data_sqes_submitted,
            worker_data_cqes_completed: diagnostics.worker_data_cqes_completed,
            worker_data_dsync_cqe_count: diagnostics.worker_data_dsync_cqe_count,
            worker_frontier_dsync_cqe_count: diagnostics.worker_frontier_dsync_cqe_count,
            worker_durability_completion_count: diagnostics.worker_durability_completion_count,
            worker_data_writev_max_iovecs: diagnostics.worker_data_writev_max_iovecs,
            worker_data_writev_coalesce_target: diagnostics.worker_data_writev_coalesce_target,
            worker_data_writev_coalesce_max_wait_us: diagnostics
                .worker_data_writev_coalesce_max_wait_us,
            worker_data_writev_sqe_count: diagnostics.worker_data_writev_sqe_count,
            worker_data_writev_buffers_coalesced: diagnostics.worker_data_writev_buffers_coalesced,
            worker_arrival: diagnostics.worker_arrival,
            worker_writev_len_hist: diagnostics.worker_writev_len_hist,
            worker_ready_frames_at_submit_sum: diagnostics.worker_ready_frames_at_submit_sum,
            worker_ready_frames_at_submit_max: diagnostics.worker_ready_frames_at_submit_max,
            worker_contiguous_ready_frames_sum: diagnostics.worker_contiguous_ready_frames_sum,
            worker_contiguous_ready_frames_max: diagnostics.worker_contiguous_ready_frames_max,
            worker_admitted_not_ready_tickets_sum: diagnostics
                .worker_admitted_not_ready_tickets_sum,
            worker_admitted_not_ready_tickets_max: diagnostics
                .worker_admitted_not_ready_tickets_max,
            worker_admitted_not_ready_nonzero_submits: diagnostics
                .worker_admitted_not_ready_nonzero_submits,
            worker_submit_reason_max_iovecs: diagnostics.worker_submit_reason_max_iovecs,
            worker_submit_reason_queue_empty: diagnostics.worker_submit_reason_queue_empty,
            worker_submit_reason_offset_gap: diagnostics.worker_submit_reason_offset_gap,
            worker_submit_reason_max_bytes: diagnostics.worker_submit_reason_max_bytes,
            worker_submit_reason_poisoned: diagnostics.worker_submit_reason_poisoned,
            worker_submit_reason_writev_disabled: diagnostics.worker_submit_reason_writev_disabled,
            worker_data_sqe_inflight_at_submit_sum: diagnostics
                .worker_data_sqe_inflight_at_submit_sum,
            worker_data_sqe_inflight_at_submit_max: diagnostics
                .worker_data_sqe_inflight_at_submit_max,
            worker_data_sqe_inflight_zero_submits: diagnostics
                .worker_data_sqe_inflight_zero_submits,
            worker_writev_joint_defer_eligible_lt4_submits: diagnostics
                .worker_writev_joint_defer_eligible_lt4_submits,
            worker_writev_joint_defer_eligible_lt8_submits: diagnostics
                .worker_writev_joint_defer_eligible_lt8_submits,
            worker_writev_coalesce_decision_eligible_polls: diagnostics
                .worker_writev_coalesce_decision_eligible_polls,
            worker_writev_coalesce_defer_starts: diagnostics.worker_writev_coalesce_defer_starts,
            worker_writev_coalesce_release_target_met: diagnostics
                .worker_writev_coalesce_release_target_met,
            worker_writev_coalesce_release_deadline_expired: diagnostics
                .worker_writev_coalesce_release_deadline_expired,
            worker_writev_coalesce_release_inflight_zero: diagnostics
                .worker_writev_coalesce_release_inflight_zero,
            worker_writev_coalesce_release_no_admitted: diagnostics
                .worker_writev_coalesce_release_no_admitted,
            worker_writev_coalesce_release_flush_or_stop: diagnostics
                .worker_writev_coalesce_release_flush_or_stop,
            worker_writev_coalesce_wait_ns: diagnostics.worker_writev_coalesce_wait_ns,
            worker_durability_ready_drain_cap_hits: diagnostics
                .worker_durability_ready_drain_cap_hits,
            worker_durability_ready_data_groups_drained: diagnostics
                .worker_durability_ready_data_groups_drained,
            worker_durability_ready_data_groups_deferred: diagnostics
                .worker_durability_ready_data_groups_deferred,
            worker_packed_data_frames: diagnostics.worker_packed_data_frames,
            worker_packed_tickets: diagnostics.worker_packed_tickets,
            worker_solo_deferred_data_frames: diagnostics.worker_solo_deferred_data_frames,
            worker_deferred_hol_blocked_polls: diagnostics.worker_deferred_hol_blocked_polls,
            worker_deferred_hol_blocked_wall_ns: diagnostics.worker_deferred_hol_blocked_wall_ns,
            worker_deferred_extent_pending_stalls: diagnostics
                .worker_deferred_extent_pending_stalls,
            worker_deferred_extent_pending_wait_ns: diagnostics
                .worker_deferred_extent_pending_wait_ns,
            worker_deferred_extent_pending_fast_skips: diagnostics
                .worker_deferred_extent_pending_fast_skips,
            worker_deferred_allocator_busy_retries: diagnostics
                .worker_deferred_allocator_busy_retries,
            #[cfg(feature = "bench")]
            worker_cpu: diagnostics.worker_cpu,
            worker_deferred_placement_cpu_ns: diagnostics.worker_deferred_placement_cpu_ns,
            worker_deferred_stamp_cpu_ns: diagnostics.worker_deferred_stamp_cpu_ns,
            worker_packed_encode_cpu_ns: diagnostics.worker_packed_encode_cpu_ns,
            worker_v8_header_flags: diagnostics.worker_v8_header_flags,
            worker_critical_path_enabled: diagnostics.worker_critical_path_enabled,
            worker_critical_path_snapshot: diagnostics.worker_critical_path_snapshot,
            dedicated_durability_diagnostics_enabled: diagnostics
                .dedicated_durability_diagnostics_enabled,
            dedicated_durability_requests: diagnostics.dedicated_durability_requests,
            dedicated_durability_wake_signals: diagnostics.dedicated_durability_wake_signals,
            dedicated_durability_coalesced_wakes: diagnostics.dedicated_durability_coalesced_wakes,
            dedicated_durability_advance_attempts: diagnostics
                .dedicated_durability_advance_attempts,
            caller_durability_driver_election_attempts: diagnostics
                .caller_durability_driver_election_attempts,
            point_buffer_preallocation_attempts: diagnostics.point_buffer_preallocation_attempts,
            point_buffer_preallocation_hits: diagnostics.point_buffer_preallocation_hits,
            point_buffer_preallocation_fallbacks: diagnostics.point_buffer_preallocation_fallbacks,
            point_resource_retirement_mode: diagnostics.point_resource_retirement_mode,
            point_resource_retirement_detached_prefixes: diagnostics
                .point_resource_retirement_detached_prefixes,
            point_resource_retirement_detached_tickets: diagnostics
                .point_resource_retirement_detached_tickets,
            point_resource_retirement_batched_prefixes: diagnostics
                .point_resource_retirement_batched_prefixes,
            point_resource_preclaim_enabled: diagnostics.point_resource_preclaim_enabled,
            point_resource_preclaim_sum_cache_enabled: diagnostics
                .point_resource_preclaim_sum_cache_enabled,
            point_resource_preclaim_after_buffer_enabled: diagnostics
                .point_resource_preclaim_after_buffer_enabled,
            point_resource_preclaim_attempts: diagnostics.point_resource_preclaim_attempts,
            point_resource_preclaim_granted: diagnostics.point_resource_preclaim_granted,
            point_resource_preclaim_promoted: diagnostics.point_resource_preclaim_promoted,
            point_resource_preclaim_invalidated: diagnostics.point_resource_preclaim_invalidated,
            point_resource_preclaim_owner_trylock_busy: diagnostics
                .point_resource_preclaim_owner_trylock_busy,
            point_resource_preclaim_owner_retired: diagnostics
                .point_resource_preclaim_owner_retired,
            point_resource_preclaim_ledger_trylock_busy: diagnostics
                .point_resource_preclaim_ledger_trylock_busy,
            point_resource_preclaim_max_preclaims: diagnostics
                .point_resource_preclaim_max_preclaims,
            point_resource_preclaim_max_live: diagnostics.point_resource_preclaim_max_live,
            point_resource_preclaim_logical_quota_rejected: diagnostics
                .point_resource_preclaim_logical_quota_rejected,
            point_resource_preclaim_source_spool_quota_rejected: diagnostics
                .point_resource_preclaim_source_spool_quota_rejected,
            point_resource_preclaim_buffer_quota_rejected: diagnostics
                .point_resource_preclaim_buffer_quota_rejected,
            point_resource_preclaim_seal_index_quota_rejected: diagnostics
                .point_resource_preclaim_seal_index_quota_rejected,
            point_resource_preclaim_recovery_workspace_rejected: diagnostics
                .point_resource_preclaim_recovery_workspace_rejected,
            point_resource_preclaim_arithmetic_rejected: diagnostics
                .point_resource_preclaim_arithmetic_rejected,
            point_resource_preclaim_invalid_charge_rejected: diagnostics
                .point_resource_preclaim_invalid_charge_rejected,
            point_resource_preclaim_fallbacks: diagnostics.point_resource_preclaim_fallbacks,
            point_resource_preclaim_revoked: diagnostics.point_resource_preclaim_revoked,
            point_resource_preclaim_abandoned: diagnostics.point_resource_preclaim_abandoned,
            point_resource_preclaim_cpu_sample_every: diagnostics
                .point_resource_preclaim_cpu_sample_every,
            point_resource_preclaim_cpu_ns: diagnostics.point_resource_preclaim_cpu_ns,
            point_resource_preclaim_cpu_samples: diagnostics.point_resource_preclaim_cpu_samples,
            point_resource_preclaim_promotion_cpu_ns: diagnostics
                .point_resource_preclaim_promotion_cpu_ns,
            point_resource_preclaim_promotion_cpu_samples: diagnostics
                .point_resource_preclaim_promotion_cpu_samples,
            max_inflight_tickets: diagnostics.max_inflight_tickets,
            ticket_window_full_wait_requests: diagnostics.ticket_window_full_wait_requests,
            ticket_window_full_wait_count: diagnostics.ticket_window_full_wait_count,
            ticket_window_full_wait_ns: diagnostics.ticket_window_full_wait_ns,
            max_inflight_tickets_observed: diagnostics.max_inflight_tickets_observed,
            progress_diagnostics: diagnostics.progress_diagnostics,
        }
    }
}

#[cfg(feature = "bench")]
impl WalIoDiagnosticsRecord {
    fn stable_with(&self, other: &Self) -> bool {
        let sliding_configuration_stable = match (
            &self.sliding_extent_preparation,
            &other.sliding_extent_preparation,
        ) {
            (Some(start), Some(end)) => start.same_configuration(end),
            (None, None) => true,
            _ => false,
        };

        self.data == other.data
            && self.frontier == other.frontier
            && self.sync == other.sync
            && self.extent_preparation == other.extent_preparation
            && self.progress_ring_enabled == other.progress_ring_enabled
            && self.progress_cursor_enabled == other.progress_cursor_enabled
            && self.cursor_direct_completion_enabled == other.cursor_direct_completion_enabled
            && self.cursor_direct_completion_select_wake_enabled
                == other.cursor_direct_completion_select_wake_enabled
            && self.coalesce_ready_target == other.coalesce_ready_target
            && self.cursor_singleton_submission_enabled == other.cursor_singleton_submission_enabled
            && self.admission_cursor_publish_fast_path_enabled
                == other.admission_cursor_publish_fast_path_enabled
            && self.point_buffer_preallocation_enabled == other.point_buffer_preallocation_enabled
            && self.independent_ack_waiter_enabled == other.independent_ack_waiter_enabled
            && self.dedicated_durability_driver_enabled == other.dedicated_durability_driver_enabled
            && self.worker_durability_enabled == other.worker_durability_enabled
            && self.worker_coalesce_mode == other.worker_coalesce_mode
            && self.worker_coordinator_retry_us == other.worker_coordinator_retry_us
            && self.worker_coordinator_retry_mode == other.worker_coordinator_retry_mode
            && self.worker_durability_state_mode == other.worker_durability_state_mode
            && self.worker_fsync_mode == other.worker_fsync_mode
            && self.worker_data_writev_max_iovecs == other.worker_data_writev_max_iovecs
            && self.worker_critical_path_enabled == other.worker_critical_path_enabled
            && self.dedicated_durability_diagnostics_enabled
                == other.dedicated_durability_diagnostics_enabled
            && self.point_resource_retirement_mode == other.point_resource_retirement_mode
            && self.max_inflight_tickets == other.max_inflight_tickets
            && self.point_resource_preclaim_enabled == other.point_resource_preclaim_enabled
            && self.point_resource_preclaim_sum_cache_enabled
                == other.point_resource_preclaim_sum_cache_enabled
            && self.point_resource_preclaim_after_buffer_enabled
                == other.point_resource_preclaim_after_buffer_enabled
            && self.point_resource_preclaim_cpu_sample_every
                == other.point_resource_preclaim_cpu_sample_every
            && sliding_configuration_stable
    }
}

/// V8 CPU times are raw sums from sampled tickets, not extrapolated totals.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
struct WalV8DigestRecord {
    payload_hash_bytes: u64,
    payload_hash_cpu_ns: u64,
    header_batch_hash_cpu_ns: u64,
    ordered_link_hash_cpu_ns: u64,
    post_encode_hash_reread_bytes: u64,
    cpu_timing_sample_rate: u64,
    cpu_timing_sampled_tickets: u64,
}

#[cfg(feature = "bench")]
fn wal_v8_digest_record(engine: &KvEngine, wal_run_info: WalRunInfo) -> Option<WalV8DigestRecord> {
    if !wal_run_info.supports_v8_diagnostics() {
        return None;
    }

    let profile = engine.write_profile();

    Some(WalV8DigestRecord {
        payload_hash_bytes: profile.wal_v8_payload_hash_bytes,
        payload_hash_cpu_ns: profile.wal_v8_payload_hash_cpu_ns,
        header_batch_hash_cpu_ns: profile.wal_v8_header_batch_hash_cpu_ns,
        ordered_link_hash_cpu_ns: profile.wal_v8_ordered_link_hash_cpu_ns,
        post_encode_hash_reread_bytes: profile.wal_v8_post_encode_hash_reread_bytes,
        cpu_timing_sample_rate: WAL_V8_HASH_CPU_SAMPLE_RATE,
        cpu_timing_sampled_tickets: profile.wal_v8_cpu_timing_sampled_tickets,
    })
}

fn print_wal_v8_digest_profile(label: &str, profile: &WalV8DigestRecord) {
    eprintln!(
        "{label}: v8 digest metrics: payload_hash_bytes={} payload_hash_cpu_ns={} header_batch_hash_cpu_ns={} ordered_link_hash_cpu_ns={} post_encode_hash_reread_bytes={} cpu_timing_sample_rate={} cpu_timing_sampled_tickets={}",
        profile.payload_hash_bytes,
        profile.payload_hash_cpu_ns,
        profile.header_batch_hash_cpu_ns,
        profile.ordered_link_hash_cpu_ns,
        profile.post_encode_hash_reread_bytes,
        profile.cpu_timing_sample_rate,
        profile.cpu_timing_sampled_tickets,
    );
}

#[cfg(feature = "bench")]
impl From<kv_engine_wrapper::mem_table::WalSyncObservation> for WalSyncObservationRecord {
    fn from(observation: kv_engine_wrapper::mem_table::WalSyncObservation) -> Self {
        Self {
            captured_target: observation.captured_target,
            decision_ticket_start: observation.decision_ticket_start,
            sync_decision_monotonic_ns: observation.sync_decision_monotonic_ns,
            written_frontier_start: observation.written_frontier_start,
            written_frontier_end: observation.written_frontier_end,
            admitted_ticket_count: observation.admitted_ticket_count,
            frames_ready_prefix_tickets: observation.frames_ready_prefix_tickets,
            data_complete_prefix_tickets: observation.data_complete_prefix_tickets,
            data_hol_blocker_ticket: observation.data_hol_blocker_ticket,
            data_hol_blocker_frames_ready: observation.data_hol_blocker_frames_ready,
            data_hol_blocker_digest_folded: observation.data_hol_blocker_digest_folded,
            data_hol_blocker_data_write_elapsed_ns: observation
                .data_hol_blocker_data_write_elapsed_ns,
            durability_ready_prefix_tickets: observation.durability_ready_prefix_tickets,
            v8_preparation_reserved_bytes: observation.v8_preparation_reserved_bytes,
            next_ticket_present: observation.next_ticket_present,
            next_ticket_frames_ready: observation.next_ticket_frames_ready,
            next_ticket_digest_folded: observation.next_ticket_digest_folded,
            next_ticket_data_complete: observation.next_ticket_data_complete,
            next_ticket_data_write_elapsed_ns: observation.next_ticket_data_write_elapsed_ns,
            write_sqes_submitted: observation.write_sqes_submitted,
            write_cqes_completed: observation.write_cqes_completed,
            groups_completed: observation.groups_completed,
            groups_covered: observation.groups_covered,
            tickets_covered: observation.tickets_covered,
            frontier_write_ns: observation.frontier_write_ns,
            fdatasync_ns: observation.duration_ns,
            durability_io_ns: observation
                .frontier_write_ns
                .saturating_add(observation.duration_ns),
            data_completion_to_frontier_start_ns: observation.data_completion_to_frontier_start_ns,
            coalescing_budget_us: observation.coalescing_budget_us,
            coalescing_waited: observation.coalescing_waited,
            coalescing_wait_ns: observation.coalescing_wait_ns,
            ready_tickets_before_coalescing: observation.ready_tickets_before_coalescing,
            ready_tickets_after_coalescing: observation.ready_tickets_after_coalescing,
            ready_tickets_gained_during_coalescing: observation
                .ready_tickets_gained_during_coalescing,
            admitted_tickets_before_coalescing: observation.admitted_tickets_before_coalescing,
            admitted_tickets_after_coalescing: observation.admitted_tickets_after_coalescing,
            duration_ns: observation.duration_ns,
            succeeded: observation.succeeded,
        }
    }
}

#[cfg(feature = "bench")]
fn configure_producer_stage_probe(engine: &KvEngine, cfg: &HarnessConfig) -> Result<()> {
    let stage = cfg
        .producer_stage_probe
        .as_deref()
        .map(|name| {
            kv_engine_wrapper::mem_table::ProducerStageProbe::parse(name).with_context(|| {
                format!(
                    "unknown --producer-stage-probe `{name}`; expected one of: {}",
                    kv_engine_wrapper::mem_table::ProducerStageProbe::ALL_NAMES.join(", ")
                )
            })
        })
        .transpose()?;
    engine.set_producer_stage_probe(stage, cfg.producer_stage_probe_sample_every.unwrap_or(256))
}

#[cfg(feature = "bench")]
#[allow(clippy::too_many_arguments)]
fn wal_pipeline_record(
    engine: &KvEngine,
    detailed: bool,
    hol_diagnostics_enabled: bool,
    completion_timeline_enabled: bool,
    durability_cycle_trace_enabled: bool,
    wal_run_info: WalRunInfo,
    wal_io_start: Option<WalIoDiagnosticsRecord>,
    wal_cpu_attribution_sample_every: Option<u64>,
) -> Result<Option<WalPipelineRecord>> {
    if !wal_run_info.runtime_counters_available() {
        return Ok(None);
    }

    let profile = engine.write_profile();
    let worker_completion = engine.wal_worker_completion_profile();
    let (wal_file_length_bytes, wal_allocated_bytes) = engine.benchmark_wal_file_usage()?;
    let wal_io_end = engine
        .benchmark_wal_io_diagnostics()
        .map(WalIoDiagnosticsRecord::from);
    let wal_io_stable = wal_io_start
        .as_ref()
        .zip(wal_io_end.as_ref())
        .map(|(start, end)| start.stable_with(end));
    let worker_critical_path =
        wal_io_start
            .as_ref()
            .zip(wal_io_end.as_ref())
            .and_then(|(start, end)| {
                (start.worker_critical_path_enabled && end.worker_critical_path_enabled)
                    .then_some(())?;
                let s = start.worker_critical_path_snapshot.as_ref()?;
                let e = end.worker_critical_path_snapshot.as_ref()?;
                Some(e.delta(s).summarize())
            });
    let sync_observations = detailed.then(|| {
        engine
            .write_profile_sync_observations()
            .into_iter()
            .map(WalSyncObservationRecord::from)
            .collect()
    });
    let durability_cycle_trace = durability_cycle_trace_enabled.then(|| {
        let (cycles, dropped_cycles) = engine.write_profile_v8_durability_cycles();
        let (resumes, dropped_client_resumes) = engine.write_profile_v8_client_resumes();
        let (total_observed_client_waits, slow_client_wait_count, client_sample_every) =
            engine.write_profile_v8_client_resume_stats();
        let mut summary = summarize_wal_v8_durability_cycle_trace(
            cycles,
            dropped_cycles,
            resumes,
            dropped_client_resumes,
            total_observed_client_waits,
            slow_client_wait_count,
            client_sample_every,
        );
        let (backlog_samples, ready_sum, inflight_sum, empty_count) =
            engine.write_profile_v8_fsync_cqe_backlog_stats();
        summary.fsync_cqe_backlog_samples = backlog_samples;
        if backlog_samples > 0 {
            summary.ready_tickets_at_fsync_cqe_mean = ready_sum as f64 / backlog_samples as f64;
            summary.inflight_data_at_fsync_cqe_mean = inflight_sum as f64 / backlog_samples as f64;
            summary.empty_queue_on_fsync_cqe_pct =
                (empty_count as f64 * 100.0) / backlog_samples as f64;
        }
        let (window_active_ns, window_full_ns, max_unretired_cycles, max_inflight_fsyncs) =
            engine.write_profile_v8_durability_window_stats();
        summary.max_unretired_cycles = max_unretired_cycles;
        summary.max_inflight_fsyncs = max_inflight_fsyncs;
        let stats = engine.write_profile_v8_fsync_stats();
        summary.dual_fsync_cycle_ratio =
            stats.dual_fsync_cycle_count as f64 / stats.retired_cycle_count.max(1) as f64;
        summary.max_submitted_inflight_fsyncs = stats.max_submitted_inflight_fsyncs;
        summary.dual_fsync_inflight_ns = stats.dual_fsync_inflight_ns;
        summary.dual_fsync_cycle_count = stats.dual_fsync_cycle_count;
        summary.completed_wait_predecessor_ns = stats.completed_wait_predecessor_ns;
        summary.fsync_completion_count = stats.fsync_completion_count;
        summary.fsync_completion_batch_count = stats.fsync_completion_batch_count;
        summary.retired_cycle_count = stats.retired_cycle_count;

        if window_active_ns > 0 {
            summary.window_full_pct = (window_full_ns as f64 * 100.0) / window_active_ns as f64;
        }
        summary
    });
    let completion_handoff_timeline =
        completion_timeline_enabled.then(|| WalCompletionHandoffTimelineRunRecord {
            sample_every: profile
                .wal_v8_completion_timeline_sample_every
                .unwrap_or_default(),
            dropped_samples: engine.wal_completion_handoff_timeline_dropped_samples(),
            samples: engine
                .wal_completion_handoff_timeline_observations()
                .into_iter()
                .map(WalCompletionHandoffTimelineRecord::from)
                .collect(),
        });
    let v8_completion_timeline = (completion_timeline_enabled
        && wal_run_info.supports_v8_diagnostics())
    .then(|| WalV8CompletionTimelineRunRecord {
        sample_every: profile
            .wal_v8_completion_timeline_sample_every
            .unwrap_or_default(),
        dropped_samples: engine.wal_v8_completion_timeline_dropped_samples(),
        samples: engine
            .wal_v8_completion_timeline_observations()
            .into_iter()
            .map(WalV8CompletionTimelineRecord::from)
            .collect(),
    });
    let v8_durability_diagnostics = profile.wal_v8_durability_sample_every.map(|sample_every| {
        let counts = engine.wal_v8_durability_diagnostic_counts();
        WalV8DurabilityDiagnosticsRunRecord {
            sample_every,
            driver_attempts: counts.driver_attempts,
            empty_driver_attempts: counts.empty_driver_attempts,
            advance_attempts: counts.advance_attempts,
            completed_advances: counts.completed_advances,
            sampled_advances: counts.sampled_advances,
            dropped_samples: counts.dropped_samples,
            waiter_allocations: counts.waiter_allocations,
            waiter_reuses: counts.waiter_reuses,
            registry_occupancy_sum: counts.registry_occupancy_sum,
            registry_spilled_registrations: counts.registry_spilled_registrations,
            targeted_publish_cycles: counts.targeted_publish_cycles,
            targeted_publish_wakeups: counts.targeted_publish_wakeups,
            handoff_wakeups: counts.handoff_wakeups,
            handoff_covered_wakeups: counts.handoff_covered_wakeups,
            poison_wakeups: counts.poison_wakeups,
            close_wakeups: counts.close_wakeups,
            publish_notify_all_count: counts.publish_notify_all_count,
            publish_notify_skipped_count: counts.publish_notify_skipped_count,
            driver_drop_notify_all_count: counts.driver_drop_notify_all_count,
            driver_drop_notify_one_count: counts.driver_drop_notify_one_count,
            durability_acquire_calls: counts.durability_acquire_calls,
            already_durable_returns: counts.already_durable_returns,
            immediate_driver_elections: counts.immediate_driver_elections,
            followers_entered: counts.followers_entered,
            follower_wait_returns: counts.follower_wait_returns,
            follower_covered_returns: counts.follower_covered_returns,
            follower_driver_handoffs: counts.follower_driver_handoffs,
            follower_rewaits: counts.follower_rewaits,
            entry_cpu_samples: counts.entry_cpu_samples,
            entry_cpu_ns: counts.entry_cpu_ns,
            phases: engine
                .wal_v8_durability_phase_observations()
                .into_iter()
                .map(WalV8DurabilityPhaseRecord::from)
                .collect(),
            follower_wait_dropped_samples: engine.wal_v8_follower_wait_dropped_samples(),
            follower_waits: engine
                .wal_v8_follower_wait_observations()
                .into_iter()
                .map(WalV8FollowerWaitRecord::from)
                .collect(),
            ack_dropped_samples: engine.wal_v8_ack_dropped_samples(),
            ack_samples: engine
                .wal_v8_ack_observations()
                .into_iter()
                .map(WalV8AckRecord::from)
                .collect(),
        }
    });
    let wal_cpu_attribution = wal_cpu_attribution_sample_every.map(|sample_every| {
        let (operations_seen, selected_producer_samples, dropped_producer_samples) =
            engine.wal_cpu_attribution_counts();
        let (data_submit_calls_seen, data_submit_selected_samples, data_submit_dropped_samples) =
            engine.wal_data_submit_sample_counts();
        let data_submit_samples = engine.wal_data_submit_cpu_samples();
        WalCpuAttributionRunRecord {
            sample_every,
            operations_seen,
            selected_producer_samples,
            dropped_producer_samples,
            dropped_thread_samples: engine.wal_cpu_thread_dropped_samples(),
            thread_cpu_time_supported: cfg!(target_os = "linux"),
            producer_samples: engine.wal_cpu_attribution_observations(),
            data_submit_calls_seen,
            data_submit_selected_samples,
            data_submit_recorded_samples: data_submit_samples.len(),
            data_submit_dropped_samples,
            data_submit_samples,
            thread_samples: engine.wal_cpu_thread_observations(),
        }
    });
    let mvcc_publication_diagnostics = engine
        .mvcc_publication_diagnostics()
        .filter(|diagnostics| diagnostics.sample_every > 0)
        .map(|diagnostics| MvccPublicationDiagnosticsRunRecord {
            sample_every: diagnostics.sample_every,
            selected_samples: diagnostics.selected_samples,
            dropped_samples: diagnostics.dropped_samples,
            thread_cpu_time_supported: cfg!(target_os = "linux"),
            samples: diagnostics.samples.into_iter().map(Into::into).collect(),
            async_counters: diagnostics.async_counters.into(),
        });
    let commit_order_trace_snapshot = engine.commit_order_trace_snapshot();
    let commit_order_trace =
        (commit_order_trace_snapshot.limit > 0).then(|| CommitOrderTraceRunRecord {
            limit: commit_order_trace_snapshot.limit,
            selected_records: commit_order_trace_snapshot.selected_records,
            dropped_records: commit_order_trace_snapshot.dropped_records,
            dropped_frontier_events: commit_order_trace_snapshot.dropped_frontier_events,
            incomplete_records: commit_order_trace_snapshot.incomplete_records,
            records: commit_order_trace_snapshot
                .records
                .into_iter()
                .map(Into::into)
                .collect(),
        });

    Ok(Some(WalPipelineRecord {
        commit_groups: profile.wal_commit_groups,
        commit_solo_groups: profile.wal_commit_solo_groups,
        commit_buffers: profile.wal_commit_buffers,
        commit_bytes: profile.wal_commit_bytes,
        worker_group_sizes: (wal_run_info.supports_v8_diagnostics()
            && wal_run_info.io_mode == "parallel"
            && profile.wal_worker_group_size_histogram_enabled)
            .then_some(WalWorkerGroupSizesRecord {
                one_ticket: profile.wal_worker_group_size_one_ticket,
                two_tickets: profile.wal_worker_group_size_two_tickets,
                three_to_four_tickets: profile.wal_worker_group_size_three_to_four_tickets,
                five_to_eight_tickets: profile.wal_worker_group_size_five_to_eight_tickets,
                nine_or_more_tickets: profile.wal_worker_group_size_nine_or_more_tickets,
            }),
        v8_data_submit_order: (wal_run_info.supports_v8_diagnostics()
            && wal_run_info.io_mode == "parallel")
            .then(
                || match std::env::var("TOYKV_BENCH_V8_DATA_SUBMIT_ORDER").as_deref() {
                    Ok("ready") => "any_ready_ticket",
                    _ => "ticket_prefix",
                },
            ),
        v8_point_direct_frame_enabled: (wal_run_info.supports_v8_diagnostics()
            && wal_run_info.io_mode == "parallel")
            .then_some(
                cfg!(feature = "bench")
                    && std::env::var("TOYKV_BENCH_V8_POINT_DIRECT_FRAME").as_deref() == Ok("1"),
            ),
        v8_point_direct_frame_encoded_count: profile.wal_v8_point_direct_frame_encoded,
        retire_durable_fast_path_count: profile.retire_durable_fast_path_count,
        retire_durable_pinned_fallback_count: profile.retire_durable_pinned_fallback_count,
        retire_owner_batch_count: profile.retire_owner_batch_count,
        retire_owner_batch_len_hist: profile.retire_owner_batch_len_hist,
        retire_extracted_spills: profile.retire_extracted_spills,
        retire_batch_ops_spills: profile.retire_batch_ops_spills,
        retire_extracted_grows: profile.retire_extracted_grows,
        retire_batch_ops_grows: profile.retire_batch_ops_grows,
        retire_items_spills: profile.retire_items_spills,
        retire_pinned_fallback: profile.retire_durable_pinned_fallback_count,
        retire_owner_switches: profile.retire_owner_switches,
        retire_ledger_entries: profile.retire_ledger_entries,
        merged_digest_frames_ready_count: profile.merged_digest_frames_ready_count,
        ordered_single_frame_submit_count: profile.ordered_single_frame_submit_count,
        fallback_out_of_order_count: profile.fallback_out_of_order_count,
        fallback_pending_nonempty_count: profile.fallback_pending_nonempty_count,
        fallback_frontier_gap_count: profile.fallback_frontier_gap_count,
        fallback_packing_count: profile.fallback_packing_count,
        fallback_multi_frame_count: profile.fallback_multi_frame_count,
        v8_data_group_size_1_count: profile.v8_data_group_size_1_count,
        v8_data_group_size_2_count: profile.v8_data_group_size_2_count,
        v8_data_group_size_3_4_count: profile.v8_data_group_size_3_4_count,
        v8_data_group_size_5_8_count: profile.v8_data_group_size_5_8_count,
        v8_data_group_size_9_16_count: profile.v8_data_group_size_9_16_count,
        v8_data_group_size_17_plus_count: profile.v8_data_group_size_17_plus_count,
        v8_hol_diagnostics_enabled: (wal_run_info.supports_v8_diagnostics()
            && wal_run_info.io_mode == "parallel")
            .then_some(hol_diagnostics_enabled),
        v8_completion_timeline,
        completion_handoff_timeline,
        v8_durability_diagnostics,
        wal_cpu_attribution,
        #[cfg(feature = "bench")]
        producer_stage_probe: engine.producer_stage_probe_snapshot(),
        #[cfg(feature = "bench")]
        v8_placement_gate_diagnostics: engine.benchmark_wal_placement_gate_diagnostics(),
        mvcc_publication_diagnostics,
        commit_order_trace,
        v8_data_submit_hol_episodes: profile.wal_v8_data_submit_hol_episodes,
        v8_data_submit_hol_wait_ns: profile.wal_v8_data_submit_hol_wait_ns,
        v8_data_submit_hol_successor_ticket_wait_ns: profile
            .wal_v8_data_submit_hol_successor_ticket_wait_ns,
        v8_data_submit_hol_max_successors: profile.wal_v8_data_submit_hol_max_successors,
        v8_digest_order_hol_tickets: profile.wal_v8_digest_order_hol_tickets,
        v8_digest_order_hol_wait_ns: profile.wal_v8_digest_order_hol_wait_ns,
        v8_data_completion_hol_tickets: profile.wal_v8_data_completion_hol_tickets,
        v8_data_completion_hol_wait_ns: profile.wal_v8_data_completion_hol_wait_ns,
        cqe_count: profile.wal_cqe_count,
        inflight_groups_max: profile.wal_inflight_groups_max,
        v8_ticket_window_full_wait_requests: profile.wal_v8_ticket_window_full_wait_requests,
        v8_ticket_window_full_wait_count: profile.wal_v8_ticket_window_full_wait_count,
        v8_ticket_window_full_wait_ns: profile.wal_v8_ticket_window_full_wait_ns,
        #[cfg(feature = "bench")]
        v8_credit_grant_batches: profile.wal_v8_credit_grant_batches,
        #[cfg(feature = "bench")]
        v8_credit_grants: profile.wal_v8_credit_grants,
        #[cfg(feature = "bench")]
        v8_credit_grant_batch_max: profile.wal_v8_credit_grant_batch_max,
        #[cfg(feature = "bench")]
        v8_credit_unclaimed_sum: profile.wal_v8_credit_unclaimed_sum,
        #[cfg(feature = "bench")]
        v8_credit_unclaimed_max: profile.wal_v8_credit_unclaimed_max,
        #[cfg(feature = "bench")]
        v8_credit_grant_to_poll_ns: profile.wal_v8_credit_grant_to_poll_ns,
        #[cfg(feature = "bench")]
        v8_credit_grant_polls: profile.wal_v8_credit_grant_polls,
        #[cfg(feature = "bench")]
        v8_credit_tickets_sampled_sum: profile.wal_v8_credit_tickets_sampled_sum,
        #[cfg(feature = "bench")]
        v8_inflight_histogram: profile.wal_v8_inflight_histogram,
        v8_inflight_tickets_max: profile.wal_v8_inflight_tickets_max,
        v8_inflight_tickets_event_sampled_occupancy_sum: profile
            .wal_v8_inflight_tickets_event_sampled_occupancy_sum,
        v8_inflight_tickets_event_sampled_occupancy_samples: profile
            .wal_v8_inflight_tickets_event_sampled_occupancy_samples,
        outstanding_write_sqes_max: profile.wal_outstanding_write_sqes_max,
        sync_count: profile.wal_sync_count,
        sync_groups_total: detailed.then_some(profile.wal_sync_groups_total),
        worker_completion_notification_cycles: worker_completion
            .wal_worker_completion_notification_cycles,
        worker_finished_groups_per_cycle_histogram: worker_completion
            .wal_worker_finished_groups_per_cycle_histogram,
        worker_completion_cycles: worker_completion.wal_worker_completion_cycles,
        worker_completion_cqes: worker_completion.wal_worker_completion_cqes,
        worker_completion_finished_groups: worker_completion.wal_worker_completion_finished_groups,
        worker_completion_permit_releases: worker_completion.wal_worker_completion_permit_releases,
        worker_group_slot_waits: worker_completion.wal_worker_group_slot_waits,
        worker_eventfd_notifications: profile.wal_worker_eventfd_notifications,
        worker_eventfd_writes: profile.wal_worker_eventfd_writes,
        preallocation_ns: profile.wal_preallocation_ns,
        fdatasync_ns: profile.wal_fdatasync_ns,
        wal_sync_wait_ns: profile.wal_sync_ns,
        frontier_writes: profile.wal_frontier_writes,
        frontier_bytes: profile.wal_frontier_bytes,
        frontier_write_ns: profile.wal_frontier_write_ns,
        v8_data_write_call_ns: profile.wal_v8_data_write_call_ns,
        sync_coalesce_wait_calls: profile.wal_sync_coalesce_wait_calls,
        sync_coalesce_wait_ns: profile.wal_sync_coalesce_wait_ns,
        memtable_insert_ns: profile.memtable_insert_ns,
        wal_file_length_bytes,
        wal_allocated_bytes,
        sync_observations,
        worker_cpu_ns_per: wal_io_start.as_ref().zip(wal_io_end.as_ref()).and_then(
            |(start, end)| {
                wal_io_stable.filter(|stable| *stable)?;
                end.worker_cpu
                    .as_ref()?
                    .cpu_ns_per(start.worker_cpu.as_ref()?)
            },
        ),
        wal_io_start,
        wal_io_end,
        wal_io_stable,
        native_preparation_wait_ns: {
            if profile.direct_tokio_point_count > 0 {
                let n = profile.direct_tokio_point_count as f64;
                eprintln!(
                    "direct_tokio_point: count={} prep_us={:.2} seq_wait_us={:.2} seq_hold_us={:.2} data_submit_us={:.2} producer_submit_completion_gap_us={:.2} reclaim_dispatches={} extent_miss_dispatches={} extent_coalesced_waits={} extent_wait_us={:.2}",
                    profile.direct_tokio_point_count,
                    profile.direct_tokio_prep_ns as f64 / (1_000.0 * n),
                    profile.direct_tokio_sequencer_wait_ns as f64 / (1_000.0 * n),
                    profile.direct_tokio_sequencer_hold_ns as f64 / (1_000.0 * n),
                    profile.direct_tokio_data_submit_ns as f64 / (1_000.0 * n),
                    profile.direct_tokio_producer_submit_completion_gap_ns as f64 / (1_000.0 * n),
                    profile.direct_tokio_reclaim_dispatches,
                    profile.direct_tokio_extent_miss_dispatches,
                    profile.direct_tokio_extent_coalesced_waits,
                    profile.direct_tokio_extent_wait_ns as f64 / (1_000.0 * n),
                );
                if profile.direct_tokio_sequencer_batch_count > 0 {
                    let batches = profile.direct_tokio_sequencer_batch_count as f64;
                    let batch_size_avg =
                        profile.direct_tokio_sequencer_batch_items_total as f64 / batches;
                    let singleton_ratio =
                        profile.direct_tokio_sequencer_singleton_batch_count as f64 / batches;
                    eprintln!(
                        "direct_tokio_batch_sequencer: batches={} batch_size_avg={:.2} batch_size_max={} singleton_ratio={:.3} queue_wait_us={:.2} leader_handoffs={}",
                        profile.direct_tokio_sequencer_batch_count,
                        batch_size_avg,
                        profile.direct_tokio_sequencer_batch_size_max,
                        singleton_ratio,
                        profile.direct_tokio_sequencer_queue_wait_ns as f64 / (1_000.0 * n),
                        profile.direct_tokio_sequencer_leader_handoff_count,
                    );
                }
            }
            Some(profile.native_preparation_wait_ns)
        },
        native_preparation_wait_count: Some(profile.native_preparation_wait_count),
        native_async_credit_wait_ns: Some(profile.native_async_credit_wait_ns),
        native_async_credit_wait_count: Some(profile.native_async_credit_wait_count),
        async_point_blocking_batch_count: Some(profile.async_point_blocking_batch_count),
        async_point_blocking_point_count: Some(profile.async_point_blocking_point_count),
        async_point_native_count: Some(profile.async_point_native_count),
        blocking_executor: None,
        worker_critical_path,
        durability_cycle_trace,
        extent_pending_diagnostics: (profile.wal_v8_extent_pending_entered_count > 0
            || profile.wal_v8_extent_pending_wake_count > 0
            || profile.wal_v8_extent_pending_bg_failure_wake_count > 0
            || profile.wal_v8_extent_pending_timer_fallback_count > 0
            || profile.wal_v8_sync_extent_prepare_count > 0
            || profile.wal_v8_credit_transfer_wait_calls > 0
            || profile.wal_v8_detached_slack_wait_calls > 0)
            .then(|| WalV8ExtentPendingDiagnosticsRecord {
                entered_count: profile.wal_v8_extent_pending_entered_count,
                lock_contended_count: profile.wal_v8_extent_pending_lock_contended_count,
                background_wait_count: profile.wal_v8_extent_pending_background_wait_count,
                wake_count: profile.wal_v8_extent_pending_wake_count,
                bg_failure_wake_count: profile.wal_v8_extent_pending_bg_failure_wake_count,
                timer_fallback_count: profile.wal_v8_extent_pending_timer_fallback_count,
                bg_pending_to_ready: summarize_ns_samples(
                    engine.wal_v8_extent_bg_pending_to_ready_samples(),
                ),
                bg_pending_to_ready_dropped_samples: engine
                    .wal_v8_extent_bg_pending_to_ready_dropped_samples(),
                bg_ready_to_retry: summarize_ns_samples(
                    engine.wal_v8_extent_bg_ready_to_retry_samples(),
                ),
                bg_ready_to_retry_dropped_samples: engine
                    .wal_v8_extent_bg_ready_to_retry_dropped_samples(),
                lock_wait_to_retry: summarize_ns_samples(
                    engine.wal_v8_extent_lock_wait_to_retry_samples(),
                ),
                lock_wait_to_retry_dropped_samples: engine
                    .wal_v8_extent_lock_wait_to_retry_dropped_samples(),
                synchronous_extent_prepare_count: profile.wal_v8_sync_extent_prepare_count,
                synchronous_extent_prepare_ns: profile.wal_v8_sync_extent_prepare_ns,
                synchronous_extent_prepare_max_ns: profile.wal_v8_sync_extent_prepare_max_ns,
                credit_transfer_wait_calls: profile.wal_v8_credit_transfer_wait_calls,
                credit_transfer_wait_yields: profile.wal_v8_credit_transfer_wait_yields,
                credit_transfer_wait_ns: profile.wal_v8_credit_transfer_wait_ns,
                detached_slack_wait_calls: profile.wal_v8_detached_slack_wait_calls,
                detached_slack_wait_yields: profile.wal_v8_detached_slack_wait_yields,
                detached_slack_wait_ns: profile.wal_v8_detached_slack_wait_ns,
            }),
        sequencer_attribution_counters: {
            let seq_diag_outer_only = matches!(
                std::env::var("TOYKV_BENCH_V8_SEQ_DIAG_OUTER_ONLY").as_deref(),
                Ok("1" | "true")
            );
            let seq_hit_rate_diag_enabled = matches!(
                std::env::var("TOYKV_BENCH_V8_SEQ_HIT_RATE_DIAG").as_deref(),
                Ok("1" | "true")
            );
            (seq_diag_outer_only
                || seq_hit_rate_diag_enabled
                || profile.wal_v8_point_buf_prealloc_hit_count > 0
                || profile.wal_v8_point_buf_prealloc_permit_exhausted_count > 0
                || profile.wal_v8_point_buf_prealloc_ineligible_count > 0
                || profile.wal_v8_in_lock_data_buf_alloc_count > 0
                || profile.wal_v8_in_lock_data_buf_prealloc_used_count > 0
                || profile.wal_v8_extent_policy_fast_path_hit_count > 0
                || profile.wal_v8_extent_policy_slow_path_lookahead_count > 0
                || profile.wal_v8_extent_policy_slow_path_fallocate_only_count > 0)
                .then_some(WalV8SequencerAttributionCountersRecord {
                    seq_diag_outer_only,
                    seq_hit_rate_diag_enabled,
                    point_buf_prealloc_hit_count: profile.wal_v8_point_buf_prealloc_hit_count,
                    point_buf_prealloc_permit_exhausted_count: profile
                        .wal_v8_point_buf_prealloc_permit_exhausted_count,
                    point_buf_prealloc_ineligible_count: profile
                        .wal_v8_point_buf_prealloc_ineligible_count,
                    in_lock_data_buf_alloc_count: profile.wal_v8_in_lock_data_buf_alloc_count,
                    in_lock_data_buf_prealloc_used_count: profile
                        .wal_v8_in_lock_data_buf_prealloc_used_count,
                    extent_policy_fast_path_hit_count: profile
                        .wal_v8_extent_policy_fast_path_hit_count,
                    extent_policy_slow_path_lookahead_count: profile
                        .wal_v8_extent_policy_slow_path_lookahead_count,
                    extent_policy_slow_path_fallocate_only_count: profile
                        .wal_v8_extent_policy_slow_path_fallocate_only_count,
                })
        },
        sequencer_handoff_trace: engine.sequencer_handoff_trace_snapshot(),
    }))
}

#[derive(Clone, Copy)]
struct ProcessCpuTimes {
    user_ms: f64,
    system_ms: f64,
    voluntary_ctx_switches: u64,
    involuntary_ctx_switches: u64,
}

fn process_cpu_times() -> Option<ProcessCpuTimes> {
    #[cfg(unix)]
    {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // SAFETY: `getrusage` initializes the output structure on success.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
            return None;
        }
        // SAFETY: the successful call above initialized the whole structure.
        let usage = unsafe { usage.assume_init() };
        let to_ms =
            |time: libc::timeval| time.tv_sec as f64 * 1_000.0 + time.tv_usec as f64 / 1_000.0;
        Some(ProcessCpuTimes {
            user_ms: to_ms(usage.ru_utime),
            system_ms: to_ms(usage.ru_stime),
            voluntary_ctx_switches: usage.ru_nvcsw.max(0) as u64,
            involuntary_ctx_switches: usage.ru_nivcsw.max(0) as u64,
        })
    }

    #[cfg(not(unix))]
    None
}

fn process_cpu_delta(
    start: Option<ProcessCpuTimes>,
    end: Option<ProcessCpuTimes>,
) -> (Option<f64>, Option<f64>) {
    match (start, end) {
        (Some(start), Some(end)) => (
            Some((end.user_ms - start.user_ms).max(0.0)),
            Some((end.system_ms - start.system_ms).max(0.0)),
        ),
        _ => (None, None),
    }
}

fn process_ctx_switch_delta(
    start: Option<ProcessCpuTimes>,
    end: Option<ProcessCpuTimes>,
) -> (Option<u64>, Option<u64>) {
    match (start, end) {
        (Some(start), Some(end)) => (
            Some(
                end.voluntary_ctx_switches
                    .saturating_sub(start.voluntary_ctx_switches),
            ),
            Some(
                end.involuntary_ctx_switches
                    .saturating_sub(start.involuntary_ctx_switches),
            ),
        ),
        _ => (None, None),
    }
}

#[cfg(all(feature = "bench", target_os = "linux"))]
mod bench_cpu_affinity {
    use std::{fs, io, path::PathBuf};

    use super::{Arc, KvEngine};
    use anyhow::{Context, Result, anyhow, ensure};
    use serde::Serialize;

    const MODE_ENV: &str = "TOYKV_BENCH_AFFINITY_MODE";
    const REPORT_ENV: &str = "TOYKV_BENCH_AFFINITY_REPORT";
    const TOPOLOGY_ENV: &str = "TOYKV_BENCH_AFFINITY_TOPOLOGY";
    const IOWQ_AFFINITY_ENV: &str = "TOYKV_BENCH_IOWQ_AFFINITY";
    const WAL_IO_WORKER_CPU_ENV: &str = "TOYKV_BENCH_WAL_IO_WORKER_CPU";
    const IO_WQ_INITIAL_WARMUP_PUTS: usize = 32_768;

    #[derive(Clone, Debug, Serialize)]
    pub struct ThreadPlacement {
        tid: libc::pid_t,
        name: String,
        allowed_cpus: Vec<usize>,
    }

    #[derive(Clone, Debug, Serialize)]
    struct WalHelperPlacement {
        tid: libc::pid_t,
        name: String,
        cpu: usize,
    }

    #[derive(Serialize)]
    pub struct WriterPlacement {
        writer_index: usize,
        tid: libc::pid_t,
        pinned_cpu: Option<usize>,
        allowed_cpus: Vec<usize>,
    }

    pub struct Capture {
        mode: String,
        format_version: u16,
        writer_count: usize,
        warmup_puts: usize,
        io_wq_worker_count_after_warmup: usize,
        report_path: PathBuf,
        topology: Vec<Vec<usize>>,
        writer_cpus: Vec<usize>,
        helper_cpus: Vec<usize>,
        io_worker_cpu_after_warmup: Option<usize>,
        iowq_affinity: String,
        expected_iowq_cpus: Vec<usize>,
        before: Vec<ThreadPlacement>,
        after_pinning: Vec<ThreadPlacement>,
        wal_helpers: Vec<WalHelperPlacement>,
    }

    pub(super) fn validate_format_version(format_version: u16) -> Result<()> {
        ensure!(
            matches!(format_version, 7..=9),
            "CPU affinity experiment supports only V7/V8/V9 PITR WAL"
        );
        Ok(())
    }

    impl Capture {
        pub fn new(
            engine: &Arc<KvEngine>,
            value: &[u8],
            pitr: bool,
            format_version: u16,
            writer_count: usize,
            workload_puts: usize,
        ) -> Result<Option<Self>> {
            let Ok(mode) = std::env::var(MODE_ENV) else {
                return Ok(None);
            };
            ensure!(
                matches!(mode.as_str(), "none" | "wal" | "wal_writers"),
                "{MODE_ENV} must be none, wal, or wal_writers"
            );
            validate_format_version(format_version)?;
            let report_path = std::env::var_os(REPORT_ENV)
                .map(PathBuf::from)
                .with_context(|| format!("{REPORT_ENV} is required for CPU affinity capture"))?;
            let topology = parse_topology()?;
            ensure!(
                topology.len() == 8 && topology.iter().all(|siblings| siblings.len() == 2),
                "the C4 affinity experiment expects 8 cores with 2 SMT siblings each"
            );
            ensure!(
                (writer_count == 8 || writer_count == 16)
                    && topology.iter().map(Vec::len).sum::<usize>() == 16,
                "the C4 affinity experiment supports 8 or 16 writers on 16 logical CPUs"
            );
            let allowed_cpus = read_thread(current_tid())?.allowed_cpus;
            ensure!(
                topology
                    .iter()
                    .flatten()
                    .all(|cpu| allowed_cpus.contains(cpu)),
                "the supplied topology includes CPUs outside the process affinity mask"
            );
            let iowq_affinity = std::env::var(IOWQ_AFFINITY_ENV).with_context(|| {
                format!("{IOWQ_AFFINITY_ENV} is required for CPU affinity capture")
            })?;
            let expected_iowq_cpus = parse_iowq_cpus(&iowq_affinity, &allowed_cpus)?;
            for siblings in &topology {
                let actual = parse_linux_cpu_list(&fs::read_to_string(format!(
                    "/sys/devices/system/cpu/cpu{}/topology/thread_siblings_list",
                    siblings[0]
                ))?)?;
                ensure!(
                    actual == *siblings,
                    "{TOPOLOGY_ENV} does not match Linux sibling topology for CPU {}",
                    siblings[0]
                );
            }
            let helper_cpus = if mode == "none" {
                Vec::new()
            } else {
                topology
                    .iter()
                    .take(5)
                    .map(|siblings| siblings[1])
                    .collect()
            };
            let io_worker_cpu_after_warmup = std::env::var(WAL_IO_WORKER_CPU_ENV)
                .ok()
                .filter(|value| !value.is_empty())
                .map(|value| {
                    value.parse::<usize>().with_context(|| {
                        format!("invalid CPU in {WAL_IO_WORKER_CPU_ENV}={value:?}")
                    })
                })
                .transpose()?;
            if mode == "none" {
                ensure!(
                    io_worker_cpu_after_warmup.is_none(),
                    "{WAL_IO_WORKER_CPU_ENV} must be empty when {MODE_ENV}=none"
                );
            } else {
                ensure!(
                    helper_cpus.first() == io_worker_cpu_after_warmup.as_ref(),
                    "{WAL_IO_WORKER_CPU_ENV} must match the WAL I/O worker's requested CPU"
                );
            }
            let writer_cpus = if mode == "wal_writers" {
                if writer_count == 8 {
                    topology.iter().map(|siblings| siblings[0]).collect()
                } else {
                    topology.iter().flatten().copied().collect()
                }
            } else {
                Vec::new()
            };

            let warmup_puts = workload_puts.min(IO_WQ_INITIAL_WARMUP_PUTS);
            warmup_io_wq(engine, value, writer_count, 0, warmup_puts, pitr)?;
            let io_wq_worker_count_after_warmup = count_io_wq_workers()?;
            ensure!(
                io_wq_worker_count_after_warmup > 0,
                "io-wq warmup created no workers after {warmup_puts} puts"
            );
            engine.reset_write_profile_measurements();

            let before = thread_snapshot()?;
            let wal_helpers = if mode == "none" {
                Vec::new()
            } else {
                pin_wal_helpers(&before, &helper_cpus, format_version)?
            };
            let after_pinning = thread_snapshot()?;

            Ok(Some(Self {
                mode,
                format_version,
                writer_count,
                warmup_puts,
                io_wq_worker_count_after_warmup,
                report_path,
                topology,
                writer_cpus,
                helper_cpus,
                io_worker_cpu_after_warmup,
                iowq_affinity,
                expected_iowq_cpus,
                before,
                after_pinning,
                wal_helpers,
            }))
        }

        pub fn writer_cpu(&self, writer_index: usize) -> Option<usize> {
            self.writer_cpus.get(writer_index).copied()
        }

        pub fn finish(self, mut writers: Vec<WriterPlacement>) -> Result<()> {
            ensure!(
                writers.len() == self.writer_count,
                "captured {} writer masks, expected {}",
                writers.len(),
                self.writer_count
            );
            writers.sort_by_key(|writer| writer.writer_index);
            ensure!(
                writers
                    .iter()
                    .enumerate()
                    .all(|(index, writer)| writer.writer_index == index),
                "writer placement indices are not a complete sequence"
            );
            let after = thread_snapshot()?;
            let after_wal_helpers = after
                .iter()
                .filter(|thread| thread.name.starts_with("wal-"))
                .collect::<Vec<_>>();
            if self.mode != "none" {
                ensure!(
                    after_wal_helpers.len() == self.wal_helpers.len(),
                    "persistent WAL helper thread set changed during the measured workload"
                );
            }
            for helper in &self.wal_helpers {
                ensure!(
                    after.iter().any(|thread| {
                        thread.tid == helper.tid && thread.allowed_cpus == [helper.cpu]
                    }),
                    "WAL helper {} (TID {}) no longer has its requested CPU mask",
                    helper.name,
                    helper.tid
                );
            }
            let io_uring_workers_after_pinning = self
                .after_pinning
                .iter()
                .filter(|thread| thread.name.starts_with("iou-wrk-"))
                .collect::<Vec<_>>();
            ensure!(
                !io_uring_workers_after_pinning.is_empty(),
                "no live io_uring workers were available to verify affinity after warmup"
            );
            ensure!(
                io_uring_workers_after_pinning
                    .iter()
                    .all(|thread| thread.allowed_cpus == self.expected_iowq_cpus),
                "post-warmup io_uring worker masks do not match requested {IOWQ_AFFINITY_ENV}={:?}: {io_uring_workers_after_pinning:?}",
                self.iowq_affinity,
            );
            let io_uring_workers_after = after
                .iter()
                .filter(|thread| thread.name.starts_with("iou-wrk-"))
                .collect::<Vec<_>>();
            let io_uring_worker_count_after = io_uring_workers_after.len();
            ensure!(
                io_uring_workers_after
                    .iter()
                    .all(|thread| thread.allowed_cpus == self.expected_iowq_cpus),
                "io_uring worker masks do not match requested {IOWQ_AFFINITY_ENV}={:?}: {io_uring_workers_after:?}",
                self.iowq_affinity,
            );
            if self.mode == "wal_writers" {
                ensure!(
                    writers.iter().all(|writer| {
                        writer.pinned_cpu.is_some_and(|cpu| {
                            self.writer_cpus.get(writer.writer_index) == Some(&cpu)
                                && writer.allowed_cpus == [cpu]
                        })
                    }),
                    "writer CPU masks do not match the requested placement"
                );
            }
            let report = serde_json::json!({
                "mode": self.mode,
                "format_version": self.format_version,
                "writer_count": self.writer_count,
                "warmup_puts": self.warmup_puts,
                "io_wq_worker_count_after_warmup": self.io_wq_worker_count_after_warmup,
                "cpu_topology_siblings": self.topology,
                "writer_cpus": self.writer_cpus,
                "wal_helper_cpus": self.helper_cpus,
                "wal_io_worker_cpu_after_io_wq_warmup": self.io_worker_cpu_after_warmup,
                "wal_helpers": self.wal_helpers,
                "io_wq_affinity": self.iowq_affinity,
                "expected_io_wq_cpus": self.expected_iowq_cpus,
                "threads_before": self.before,
                "threads_after_pinning": self.after_pinning,
                "io_uring_workers_after_pinning": io_uring_workers_after_pinning,
                "io_uring_workers_after": io_uring_workers_after,
                "writers": writers,
                "threads_after_workload": after,
                "io_uring_worker_count_after": io_uring_worker_count_after,
            });
            fs::write(&self.report_path, serde_json::to_vec_pretty(&report)?)?;
            Ok(())
        }
    }

    pub fn place_writer(writer_index: usize, cpu: Option<usize>) -> Result<WriterPlacement> {
        if let Some(cpu) = cpu {
            set_affinity(0, cpu)?;
        }
        let tid = current_tid();
        let thread = read_thread(tid)?;
        Ok(WriterPlacement {
            writer_index,
            tid,
            pinned_cpu: cpu,
            allowed_cpus: thread.allowed_cpus,
        })
    }

    fn warmup_io_wq(
        engine: &Arc<KvEngine>,
        value: &[u8],
        writer_count: usize,
        base_index: usize,
        warmup_puts: usize,
        pitr: bool,
    ) -> Result<()> {
        ensure!(
            writer_count > 0,
            "io-wq warmup requires at least one writer"
        );
        if warmup_puts == 0 {
            return Ok(());
        }
        let warmup_thread_count = writer_count.saturating_mul(2).min(warmup_puts);
        let per_thread = warmup_puts / warmup_thread_count;
        let remainder = warmup_puts % warmup_thread_count;
        let start_barrier = Arc::new(std::sync::Barrier::new(warmup_thread_count + 1));
        let mut handles = Vec::with_capacity(warmup_thread_count);
        for writer_index in 0..warmup_thread_count {
            let engine = Arc::clone(engine);
            let value = value.to_vec();
            let thread_ops = per_thread + usize::from(writer_index < remainder);
            let start_index = base_index + writer_index * per_thread + remainder.min(writer_index);
            let start_barrier = Arc::clone(&start_barrier);
            handles.push(std::thread::spawn(move || -> Result<()> {
                start_barrier.wait();
                for index in start_index..start_index + thread_ops {
                    let key = format!("affinity-warmup-{index:08}");
                    super::with_pitr_admission_retry(pitr, || engine.put(key.as_bytes(), &value))?;
                }

                Ok(())
            }));
        }
        start_barrier.wait();

        let mut first_error = None;
        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    first_error.get_or_insert(error);
                }
                Err(_) => {
                    first_error.get_or_insert_with(|| anyhow!("io-wq warmup thread panicked"));
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        Ok(())
    }

    fn count_io_wq_workers() -> Result<usize> {
        Ok(thread_snapshot()?
            .iter()
            .filter(|thread| thread.name.starts_with("iou-wrk-"))
            .count())
    }

    fn pin_wal_helpers(
        threads: &[ThreadPlacement],
        cpus: &[usize],
        format_version: u16,
    ) -> Result<Vec<WalHelperPlacement>> {
        let mut helpers = Vec::new();
        for thread in threads
            .iter()
            .filter(|thread| thread.name.starts_with("wal-"))
        {
            let Some((role, cpu_index)) = wal_role(&thread.name) else {
                anyhow::bail!("unrecognized persistent WAL thread name {:?}", thread.name);
            };
            let cpu = *cpus
                .get(cpu_index)
                .with_context(|| format!("missing CPU assignment for WAL role {role}"))?;
            ensure!(
                thread.allowed_cpus.contains(&cpu),
                "WAL role {role} cannot be pinned to unavailable CPU {cpu}"
            );
            set_affinity(thread.tid, cpu)?;
            helpers.push(WalHelperPlacement {
                tid: thread.tid,
                name: thread.name.clone(),
                cpu,
            });
        }

        let has_role = |prefix: &str| helpers.iter().any(|helper| helper.name.starts_with(prefix));
        ensure!(has_role("wal-io-worker"), "WAL I/O worker was not found");
        if format_version == 7 {
            ensure!(
                has_role("wal-sync-coord") && has_role("wal-ordered-pa"),
                "V7 sync coordinator or ordered packer was not found"
            );
        } else {
            ensure!(
                has_role("wal-v8-completi"),
                "V8 completion reaper was not found"
            );
        }
        Ok(helpers)
    }

    fn wal_role(name: &str) -> Option<(&'static str, usize)> {
        if name.starts_with("wal-io-worker") {
            Some(("io-worker", 0))
        } else if name.starts_with("wal-sync-coord") {
            Some(("sync-coordinator", 1))
        } else if name.starts_with("wal-v8-completi") {
            Some(("v8-completion-reaper", 1))
        } else if name.starts_with("wal-ordered-pa") {
            Some(("ordered-packer", 2))
        } else if name.starts_with("wal-v7-extent-i") {
            Some(("v7-extent-initializer", 3))
        } else if name.starts_with("wal-extent-init") {
            Some(("extent-initializer", 4))
        } else {
            None
        }
    }

    fn parse_topology() -> Result<Vec<Vec<usize>>> {
        let value = std::env::var(TOPOLOGY_ENV)
            .with_context(|| format!("{TOPOLOGY_ENV} is required for CPU affinity capture"))?;
        let topology = value
            .split(';')
            .map(|core| {
                let mut siblings = core
                    .split(',')
                    .map(|cpu| {
                        cpu.parse::<usize>()
                            .with_context(|| format!("invalid CPU in {TOPOLOGY_ENV}"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                siblings.sort_unstable();
                ensure!(
                    siblings.len() == 2 && siblings[0] != siblings[1],
                    "each {TOPOLOGY_ENV} core group must contain two unique siblings"
                );
                ensure!(
                    siblings.iter().all(|cpu| *cpu < libc::CPU_SETSIZE as usize),
                    "{TOPOLOGY_ENV} contains a CPU ID outside cpu_set_t"
                );
                Ok(siblings)
            })
            .collect::<Result<Vec<_>>>()?;
        let all_cpus = topology
            .iter()
            .flatten()
            .copied()
            .collect::<std::collections::HashSet<_>>();
        ensure!(
            all_cpus.len() == topology.len() * 2,
            "{TOPOLOGY_ENV} must not repeat a logical CPU"
        );
        Ok(topology)
    }

    fn parse_iowq_cpus(value: &str, allowed_cpus: &[usize]) -> Result<Vec<usize>> {
        if value == "all" {
            return Ok(allowed_cpus.to_vec());
        }

        let cpu_list = value
            .strip_prefix("cpu:")
            .or_else(|| value.strip_prefix("cpus:"))
            .with_context(|| {
                format!("{IOWQ_AFFINITY_ENV} must be 'all', 'cpu:<id>', or 'cpus:<id>,<id>'")
            })?;
        let mut cpus = cpu_list
            .split(',')
            .map(|cpu| {
                let cpu = cpu
                    .parse::<usize>()
                    .with_context(|| format!("invalid CPU in {IOWQ_AFFINITY_ENV}={value:?}"))?;
                ensure!(
                    cpu < libc::CPU_SETSIZE as usize,
                    "io-wq CPU {cpu} exceeds cpu_set_t"
                );
                ensure!(
                    allowed_cpus.contains(&cpu),
                    "io-wq CPU {cpu} is outside the process affinity mask"
                );
                Ok(cpu)
            })
            .collect::<Result<Vec<_>>>()?;
        cpus.sort_unstable();
        ensure!(
            !cpus.is_empty(),
            "io-wq affinity CPU list must not be empty"
        );
        ensure!(
            cpus.windows(2).all(|pair| pair[0] != pair[1]),
            "io-wq affinity CPU list must not contain duplicates"
        );
        Ok(cpus)
    }

    fn set_affinity(tid: libc::pid_t, cpu: usize) -> Result<()> {
        ensure!(
            cpu < libc::CPU_SETSIZE as usize,
            "CPU {cpu} exceeds cpu_set_t"
        );
        // SAFETY: cpu_set_t is an integer bitset; zero initializes an empty mask.
        let mut mask = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
        // SAFETY: `cpu` was checked against CPU_SETSIZE and `mask` is writable.
        unsafe { libc::CPU_SET(cpu, &mut mask) };
        // SAFETY: the mask is initialized and `tid` is either zero (current thread)
        // or a TID read from /proc/self/task; the full mask size is supplied.
        let result =
            unsafe { libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &mask) };
        ensure!(
            result == 0,
            "set CPU affinity for TID {tid} to CPU {cpu}: {}",
            io::Error::last_os_error()
        );
        Ok(())
    }

    fn current_tid() -> libc::pid_t {
        // SAFETY: gettid has no pointers or preconditions and returns this thread's ID.
        unsafe { libc::gettid() }
    }

    fn thread_snapshot() -> Result<Vec<ThreadPlacement>> {
        let mut threads = Vec::new();
        for entry in fs::read_dir("/proc/self/task")? {
            let entry = entry?;
            let tid = entry
                .file_name()
                .to_str()
                .context("non-UTF8 TID in /proc/self/task")?
                .parse::<libc::pid_t>()
                .context("invalid TID in /proc/self/task")?;
            match read_thread(tid) {
                Ok(thread) => threads.push(thread),
                Err(error)
                    if error
                        .downcast_ref::<io::Error>()
                        .is_some_and(|error| error.kind() == io::ErrorKind::NotFound) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        threads.sort_by_key(|thread| thread.tid);
        Ok(threads)
    }

    fn read_thread(tid: libc::pid_t) -> Result<ThreadPlacement> {
        let status = fs::read_to_string(format!("/proc/self/task/{tid}/status"))?;
        let field = |name: &str| -> Result<&str> {
            status
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .map(str::trim)
                .with_context(|| format!("missing {name} for TID {tid}"))
        };
        let name = field("Name:")?.to_owned();
        let allowed_cpus = parse_linux_cpu_list(field("Cpus_allowed_list:")?)?;
        Ok(ThreadPlacement {
            tid,
            name,
            allowed_cpus,
        })
    }

    fn parse_linux_cpu_list(value: &str) -> Result<Vec<usize>> {
        let mut cpus = Vec::new();
        for part in value.trim().split(',') {
            let (start, end) = match part.split_once('-') {
                Some((start, end)) => (start.parse::<usize>()?, end.parse::<usize>()?),
                None => {
                    let cpu = part.parse::<usize>()?;
                    (cpu, cpu)
                }
            };
            ensure!(start <= end, "invalid CPU range {part:?}");
            cpus.extend(start..=end);
        }
        Ok(cpus)
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct MeasurementCounters {
    block_cache_entry_count: u64,
    block_cache_hit_count: u64,
    block_cache_miss_count: u64,
    block_cache_admitted_count: u64,
    block_cache_rejected_count: u64,
    block_cache_evicted_count: u64,
    wal_commit_groups: u64,
    wal_commit_solo_groups: u64,
    wal_commit_buffers: u64,
    wal_commit_bytes: u64,
    value_cache_hit_count: u64,
    value_cache_miss_count: u64,
    vlog_total_bytes: Option<u64>,
    vlog_file_count: Option<u32>,
    vlog_gc_entries_rewritten: Option<u64>,
    vlog_gc_bytes_rewritten: Option<u64>,
    vlog_gc_files_processed: Option<u64>,
    compaction_filter_entries_eligible: u64,
    compaction_filter_entries_dropped: u64,
    compaction_filter_bytes_dropped: u64,
    compaction_filter_filters_active: usize,
    range_tombstone_active_count: u64,
    range_tombstone_immutable_count: u64,
    range_tombstone_sst_count: u64,
    range_tombstone_total_sst_fragment_count: u64,
    parallel_scan_planned_scans: u64,
    parallel_scan_single_shard_fallback_scans: u64,
    parallel_scan_total_shards_planned: u64,
    parallel_scan_rows_emitted: u64,
    parallel_scan_bytes_emitted: u64,
}

#[derive(Clone, Debug, Serialize)]
struct CounterSnapshotsRecord {
    before: MeasurementCounters,
    after: MeasurementCounters,
}

#[derive(Clone, Serialize)]
struct SteadyStateTaskRecord {
    clients: usize,
    warmup_secs: u64,
    measurement_secs: u64,
    operation_mix: String,
    operation_mix_period: usize,
    operation_mix_scheduler: &'static str,
    key_selection: &'static str,
    scan_limit: usize,
    seed: u64,
    rng_algorithm: &'static str,
    rng_crate_version: &'static str,
    seed_derivation: &'static str,
    scramble_function: &'static str,
    zipfian_exponent: Option<f64>,
    key_format: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_hot_set: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_reads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_updates: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_retries: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_conflict_latency: Option<bool>,
}

#[derive(Clone, Serialize)]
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

#[derive(Clone, Serialize)]
struct ThroughputRecord {
    window_secs: u64,
    complete_windows: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    operations: Option<RateWindowRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reads: Option<RateWindowRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    writes: Option<RateWindowRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    logical_bytes: Option<RateWindowRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    read_logical_bytes: Option<RateWindowRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    write_logical_bytes: Option<RateWindowRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scan_rows: Option<RateWindowRecord>,
}

#[derive(Clone, Serialize)]
struct RateWindowRecord {
    total: u64,
    avg_per_sec: f64,
    p1_per_sec: f64,
    p50_per_sec: f64,
    p95_per_sec: f64,
    p99_per_sec: f64,
    min_per_sec: f64,
    max_per_sec: f64,
}

#[derive(Clone, Serialize)]
struct ValidationRecord {
    errors: u64,
    read_hits: u64,
    read_misses: u64,
    expected_read_hits: Option<u64>,
    expected_read_misses: Option<u64>,
    observed_operation_mix: String,
    scan_count_errors: u64,
    scan_order_errors: u64,
    scan_key_errors: u64,
    transaction_attempts: u64,
    transaction_commits: u64,
    transaction_conflicts: u64,
    selected_operations: u64,
    completed_operations: u64,
    min_completed_operations: u64,
    complete_period_operations: u64,
    tail_operations: u64,
    tail_gets: u64,
    tail_puts: u64,
}

#[derive(Clone, Serialize)]
struct DrainRecord {
    flush_drain_ms: f64,
    background_drain_ms: Option<f64>,
    background_drain_status: &'static str,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct GoldenManifestRecord {
    manifest_schema: String,
    manifest_path: String,
    manifest_digest: String,
    key_count: usize,
    value_size: usize,
    key_format: String,
    engine_options: EngineOptionsRecord,
    engine_options_hash: String,
    source_commit: String,
    sst_file_count: usize,
    vlog_file_count: usize,
    level_layout: String,
    settle_status: String,
    settle_elapsed_ms: f64,
    settle_timeout_secs: Option<u64>,
}

#[derive(Serialize)]
struct GoldenManifestDigestRecord<'a> {
    manifest_schema: &'a str,
    key_count: usize,
    value_size: usize,
    key_format: &'a str,
    engine_options: &'a EngineOptionsRecord,
    engine_options_hash: &'a str,
    source_commit: &'a str,
    sst_file_count: usize,
    vlog_file_count: usize,
    level_layout: &'a str,
    settle_status: &'a str,
    settle_timeout_secs: Option<u64>,
}

#[derive(Serialize)]
struct LegacyGoldenManifestDigestRecord<'a> {
    manifest_schema: &'a str,
    key_count: usize,
    value_size: usize,
    key_format: &'a str,
    engine_options: &'a LegacyEngineOptionsRecord<'a>,
    engine_options_hash: &'a str,
    source_commit: &'a str,
    sst_file_count: usize,
    vlog_file_count: usize,
    level_layout: &'a str,
    settle_status: &'a str,
    settle_timeout_secs: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
struct GoldenBaselineRecord {
    sst_file_count: usize,
    vlog_file_count: usize,
    level_layout: String,
    counters: MeasurementCounters,
}

fn print_write_profile(engine: &KvEngine, label: &str) {
    let p = engine.write_profile();
    print_write_profile_snapshot(&p, label);
}

fn print_write_profile_snapshot(
    p: &kv_engine_wrapper::mem_table::WriteProfileSnapshot,
    label: &str,
) {
    if let Some(report) = p.format_report(label) {
        eprintln!("{report}");
    }
}

fn start_hotpath_profile(enabled: bool) -> Option<kv_engine::profiling::HotpathGuard> {
    if !enabled {
        return None;
    }

    let guard = kv_engine::profiling::start_hotpath_profile("write-perf");
    if guard.is_some() {
        eprintln!(
            "hotpath-profile enabled; set HOTPATH_TIME_SAMPLING_RATE=0.1 to reduce timing overhead and HOTPATH_METRICS_SERVER_OFF=true in restricted environments"
        );
    }

    guard
}

fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(path) = args.validate_json.as_ref() {
        return validate_json_artifact(path);
    }

    let bench_arg = args.bench.clone();
    let cfg = HarnessConfig::from_args(args);
    validate_config(&cfg)?;
    validate_run_mode(&cfg, bench_arg.as_deref())?;
    let _hotpath_guard = start_hotpath_profile(cfg.profile);
    if cfg.prepare_golden {
        let measurements = vec![prepare_steady_state_golden(&cfg)?];
        return emit_measurements(&cfg, &measurements);
    }
    let workloads = select_workloads(bench_arg.as_deref(), &cfg)?;
    validate_selected_workloads(&cfg, &workloads)?;

    let mut all_measurements = Vec::new();
    for workload in workloads {
        all_measurements.extend((workload.run)(&cfg)?);
    }

    emit_measurements(&cfg, &all_measurements)
}

fn select_workloads(
    filter: Option<&str>,
    cfg: &HarnessConfig,
) -> Result<Vec<&'static WorkloadSpec>> {
    match filter {
        None => {
            let skip_wal_rows = cfg.wal_override == Some(false);
            let selected: Vec<_> = WORKLOADS
                .iter()
                .filter(|workload| workload.suite == cfg.suite)
                .filter(|workload| !(skip_wal_rows && workload.requires_wal))
                .filter(|workload| {
                    !(cfg.clone_golden
                        && matches!(workload.name, "sustained_ingest" | "transaction_contention"))
                })
                .collect();
            anyhow::ensure!(
                !selected.is_empty(),
                "no workloads remain for the selected suite and WAL setting"
            );

            Ok(selected)
        }
        Some(filter) => {
            let mut selected = Vec::new();
            for name in filter.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if name == "readreverse" {
                    bail!(
                        "workload `readreverse` is unsupported until reverse iteration exists; use `readseq_validate_order` for the current forward-scan placeholder"
                    );
                }
                let workload = WORKLOADS
                    .iter()
                    .find(|w| w.name == name || w.aliases.contains(&name))
                    .with_context(|| format!("unknown workload: {name}"))?;
                anyhow::ensure!(
                    workload.suite == cfg.suite,
                    "workload `{}` belongs to the {} suite; rerun with --suite {}",
                    workload.name,
                    suite_arg_name(workload.suite),
                    suite_arg_name(workload.suite)
                );
                anyhow::ensure!(
                    !(workload.requires_wal && cfg.wal_override == Some(false)),
                    "workload `{}` requires WAL and cannot be used with --no-wal",
                    workload.name
                );
                selected.push(workload);
            }

            Ok(selected)
        }
    }
}

fn validate_selected_workloads(cfg: &HarnessConfig, workloads: &[&WorkloadSpec]) -> Result<()> {
    if workloads.iter().any(|w| w.name == "wal_mixed_point_batch") {
        anyhow::ensure!(
            cfg.threads >= 2,
            "wal_mixed_point_batch requires --threads >= 2"
        );
        let batch_threads = resolved_mixed_batch_threads(cfg);
        anyhow::ensure!(
            batch_threads >= 1 && batch_threads < cfg.threads,
            "wal_mixed_point_batch requires 1 <= --mixed-batch-threads < --threads (got mixed_batch_threads={batch_threads}, threads={})",
            cfg.threads
        );
    }

    if cfg.alloc_sample_every.is_some() {
        anyhow::ensure!(
            workloads.iter().any(|w| matches!(
                w.name,
                "wal_concurrent"
                    | "wal_async_point"
                    | "wal_batch_concurrent"
                    | "wal_mixed_point_batch"
            )),
            "--alloc-sample-every requires at least one supported WAL workload: wal_concurrent, wal_async_point, wal_batch_concurrent, or wal_mixed_point_batch"
        );
    }

    if cfg.pitr {
        anyhow::ensure!(
            workloads.len() == 1
                && matches!(
                    workloads[0].name,
                    "wal_concurrent"
                        | "wal_batch_concurrent"
                        | "wal_async_point"
                        | "wal_mixed_point_batch"
                ),
            "--pitr supports only one WAL comparison workload: wal_concurrent, wal_batch_concurrent, wal_async_point, or wal_mixed_point_batch"
        );
        let batch_size = if workloads[0].name == "wal_batch_concurrent" {
            cfg.wal_batch_size
        } else {
            1
        };
        pitr_workload_limits(cfg, batch_size)?;
    }

    if cfg.clone_golden {
        for workload in workloads {
            anyhow::ensure!(
                !matches!(workload.name, "sustained_ingest" | "transaction_contention"),
                "--clone-golden is not supported for {}; select a read or mixed steady-state workload",
                workload.name
            );
        }
    }

    Ok(())
}

fn emit_measurements(cfg: &HarnessConfig, measurements: &[BenchMeasurement]) -> Result<()> {
    for measurement in measurements {
        match cfg.output {
            OutputFormat::Text => {
                println!("{}", measurement.summary);
            }
            OutputFormat::Json => {
                println!("{}", serde_json::to_string(&measurement.record)?);
            }
            OutputFormat::Both => {
                eprintln!("{}", measurement.summary);
                println!("{}", serde_json::to_string(&measurement.record)?);
            }
        }
    }

    Ok(())
}

fn validate_json_artifact(path: &Path) -> Result<()> {
    let contents =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let mut rows = 0usize;
    for (idx, line) in contents.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        rows += 1;
        let record: serde_json::Value = serde_json::from_str(line)
            .with_context(|| format!("{}:{} is not valid JSON", path.display(), idx + 1))?;
        validate_json_record(&record)
            .with_context(|| format!("{}:{} failed validation", path.display(), idx + 1))?;
    }
    anyhow::ensure!(
        rows > 0,
        "{} contained no JSON records to validate",
        path.display()
    );
    eprintln!("validated {rows} JSON record(s) from {}", path.display());

    Ok(())
}

fn validate_json_record(record: &serde_json::Value) -> Result<()> {
    let schema = json_str(record, "schema")?;

    match schema {
        JSON_SCHEMA_V1 => Ok(()),
        JSON_SCHEMA_V2 => validate_steady_state_json_record(record),
        other => bail!("unsupported schema `{other}`"),
    }
}

fn validate_steady_state_json_record(record: &serde_json::Value) -> Result<()> {
    anyhow::ensure!(
        json_str(record, "suite")? == "steady_state",
        "steady-state v2 rows must use suite steady_state"
    );

    let phase = json_str(record, "phase")?;

    match phase {
        "prepare" => {
            anyhow::ensure!(
                json_str(record, "workload")? == "prepare_golden",
                "prepare rows must use workload prepare_golden"
            );
            anyhow::ensure!(
                json_str(record, "measurement")? == "bulk_load",
                "prepare rows must use measurement bulk_load"
            );
            let manifest = json_object(record, "golden_manifest")?;
            validate_golden_manifest_json(manifest)?;
            validate_golden_manifest_matches_record(manifest, record)?;
            let drain = json_object(record, "drain")?;
            validate_drain_json(drain)?;

            Ok(())
        }
        "measurement" => validate_steady_state_measurement_json(record),
        other => bail!("unsupported steady-state phase `{other}`"),
    }
}

fn validate_steady_state_measurement_json(record: &serde_json::Value) -> Result<()> {
    let workload = json_str(record, "workload")?;
    validate_known_steady_state_workload(workload)?;
    validate_measurement_label(workload, json_str(record, "measurement")?)?;
    let params = json_object(record, "params")?;
    let task = json_object(record, "task")?;
    validate_steady_state_task_json(task, params, workload)?;
    validate_transaction_engine_options_json(record, workload)?;
    validate_counter_snapshots_json(record)?;
    let validation = json_object(record, "validation")?;
    let drain = json_object(record, "drain")?;
    validate_validation_json(validation)?;
    validate_workload_validation_json(validation, workload, task)?;

    validate_drain_json(drain)?;
    if let Some(manifest) = record.get("golden_manifest") {
        validate_golden_manifest_json(manifest)?;
        validate_golden_manifest_matches_record(manifest, record)?;
    }
    if workload != "idle" {
        let completed_operations = json_u64(validation, "completed_operations")?;
        anyhow::ensure!(
            completed_operations > 0,
            "validation.completed_operations must be greater than zero for non-idle measurement rows"
        );
        validate_non_idle_throughput_json(
            json_object(record, "throughput")?,
            workload,
            task,
            completed_operations,
        )?;
        validate_non_idle_latency_json(
            json_object(record, "latency")?,
            json_u64(validation, "selected_operations")?,
            json_u64(task, "clients")?,
        )?;
        let result_ops = json_u64(json_object(record, "result")?, "ops")?;
        anyhow::ensure!(
            result_ops == completed_operations,
            "result.ops must match validation.completed_operations"
        );
    } else {
        anyhow::ensure!(
            json_u64(validation, "completed_operations")? == 0,
            "idle validation.completed_operations must be zero"
        );
        anyhow::ensure!(
            record.get("throughput").is_none(),
            "idle measurement rows must not include throughput"
        );
        anyhow::ensure!(
            record.get("latency").is_none(),
            "idle measurement rows must not include latency"
        );
        let result = json_object(record, "result")?;
        let result_ops = json_u64(result, "ops")?;
        anyhow::ensure!(
            result_ops == 0,
            "idle result.ops must match validation.completed_operations"
        );
    }

    Ok(())
}

fn validate_transaction_engine_options_json(
    record: &serde_json::Value,
    workload: &str,
) -> Result<()> {
    if workload != "transaction_contention" {
        return Ok(());
    }

    let engine_options: EngineOptionsRecord =
        serde_json::from_value(json_object(record, "engine_options")?.clone())
            .context("engine_options must match engine options schema")?;
    anyhow::ensure!(
        engine_options.serializable,
        "transaction_contention engine_options.serializable must be true"
    );

    Ok(())
}

fn validate_measurement_label(workload: &str, measurement: &str) -> Result<()> {
    let expected = match workload {
        "idle" => "idle_wait",
        "point_read_missing_in_range" => "negative_point_get",
        "point_read_uniform" | "point_read_zipfian" => "point_get",
        "range_scan_uniform" => "range_scan",
        "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian" => "mixed_closed_loop",
        "sustained_ingest" => "write_closed_loop",
        "transaction_contention" => "serializable_hot_set",
        other => bail!("unknown steady-state workload `{other}`"),
    };
    anyhow::ensure!(
        measurement == expected,
        "{workload} measurement must be {expected}"
    );

    Ok(())
}

fn validate_known_steady_state_workload(workload: &str) -> Result<()> {
    anyhow::ensure!(
        matches!(
            workload,
            "idle"
                | "point_read_missing_in_range"
                | "point_read_uniform"
                | "point_read_zipfian"
                | "range_scan_uniform"
                | "read_heavy_zipfian"
                | "balanced_zipfian"
                | "update_heavy_zipfian"
                | "sustained_ingest"
                | "transaction_contention"
        ),
        "unknown steady-state workload `{workload}`"
    );

    Ok(())
}

fn validate_steady_state_task_json(
    task: &serde_json::Value,
    params: &serde_json::Value,
    workload: &str,
) -> Result<()> {
    let clients = json_u64(task, "clients")?;
    if workload == "idle" {
        anyhow::ensure!(clients == 0, "idle task.clients must be zero");
    } else {
        anyhow::ensure!(clients > 0, "task.clients must be greater than zero");
    }
    validate_task_u64_matches_params(task, params, "clients")?;
    validate_task_u64_matches_params(task, params, "warmup_secs")?;
    validate_task_u64_matches_params(task, params, "measurement_secs")?;
    validate_task_u64_matches_params(task, params, "operation_mix_period")?;
    validate_task_u64_matches_params(task, params, "scan_limit")?;
    validate_task_u64_matches_params(task, params, "seed")?;
    validate_task_str_matches_params(task, params, "operation_mix")?;
    validate_task_str_matches_params(task, params, "key_selection")?;
    validate_task_str_matches_params(task, params, "rng_algorithm")?;
    if json_optional_str(params, "seed_derivation")?.is_some() {
        validate_task_str_matches_params(task, params, "seed_derivation")?;
    }
    validate_steady_state_task_shape(task, workload)?;

    for field in [
        "operation_mix",
        "operation_mix_scheduler",
        "key_selection",
        "rng_algorithm",
        "rng_crate_version",
        "seed_derivation",
        "scramble_function",
        "key_format",
    ] {
        anyhow::ensure!(
            !json_str(task, field)?.is_empty(),
            "task.{field} must be non-empty"
        );
    }
    anyhow::ensure!(
        json_str(task, "key_format")? == "be_u64_plus_ascii_zero_padding_20b",
        "task.key_format must be be_u64_plus_ascii_zero_padding_20b"
    );
    if let Some(zipfian_exponent) = task.get("zipfian_exponent") {
        anyhow::ensure!(
            zipfian_exponent.is_null() || zipfian_exponent.as_f64().is_some(),
            "task.zipfian_exponent must be numeric or null"
        );
    }

    if workload == "transaction_contention" {
        validate_task_u64_matches_params(task, params, "transaction_hot_set")?;
        validate_task_u64_matches_params(task, params, "transaction_reads")?;
        validate_task_u64_matches_params(task, params, "transaction_updates")?;
        validate_task_u64_matches_params(task, params, "transaction_retries")?;
        anyhow::ensure!(
            json_u64(task, "transaction_hot_set")? > 0,
            "task.transaction_hot_set must be greater than zero"
        );
        anyhow::ensure!(
            json_u64(task, "transaction_reads")? > 0,
            "task.transaction_reads must be greater than zero"
        );
        anyhow::ensure!(
            json_u64(task, "transaction_updates")? > 0,
            "task.transaction_updates must be greater than zero"
        );
        anyhow::ensure!(
            json_bool(task, "transaction_conflict_latency")?,
            "task.transaction_conflict_latency must be true"
        );
    } else {
        for field in [
            "transaction_hot_set",
            "transaction_reads",
            "transaction_updates",
            "transaction_retries",
            "transaction_conflict_latency",
        ] {
            anyhow::ensure!(
                json_required(task, field).is_err() || json_required(task, field)?.is_null(),
                "task.{field} is only valid for transaction_contention"
            );
        }
    }

    Ok(())
}

fn validate_steady_state_task_shape(task: &serde_json::Value, workload: &str) -> Result<()> {
    let period = usize::try_from(json_u64(task, "operation_mix_period")?)
        .context("task.operation_mix_period does not fit usize")?;

    let operation_mix = json_str(task, "operation_mix")?;
    match workload {
        "idle" => {
            validate_task_fixed_shape(task, "idle_wait", "none", "none", None)?;
            anyhow::ensure!(
                operation_mix == "idle=1.0",
                "idle task.operation_mix must be idle=1.0"
            );
            anyhow::ensure!(period == 1, "idle task.operation_mix_period must be 1");
        }
        "point_read_uniform" => {
            validate_task_fixed_shape(task, "closed_loop_read_only", "uniform", "none", None)?;
            validate_read_only_operation_mix(operation_mix, period)?;
        }
        "point_read_missing_in_range" => {
            validate_task_fixed_shape(
                task,
                "closed_loop_read_only",
                "uniform_absent_reserved_padding",
                "none",
                None,
            )?;
            validate_read_only_operation_mix(operation_mix, period)?;
        }
        "point_read_zipfian" => {
            validate_task_fixed_shape(
                task,
                "closed_loop_read_only",
                "scrambled_zipfian_0.99",
                "splitmix64(rank) % record_count",
                Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            )?;
            validate_read_only_operation_mix(operation_mix, period)?;
        }
        "range_scan_uniform" => {
            validate_task_fixed_shape(task, "closed_loop_scan", "uniform", "none", None)?;
            validate_scan_only_operation_mix(operation_mix, period)?;
        }
        "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian" => {
            validate_task_fixed_shape(
                task,
                "per_client_shuffled_period_cycle",
                "scrambled_zipfian_0.99",
                "splitmix64(rank) % record_count",
                Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            )?;
            SteadyStateOperationMix::parse(operation_mix, period)?;
        }
        "sustained_ingest" => {
            validate_task_fixed_shape(
                task,
                "closed_loop_unique_sequential",
                "unique_sequential",
                "none",
                None,
            )?;
            validate_write_only_operation_mix(operation_mix, period)?;
        }
        "transaction_contention" => {
            validate_task_fixed_shape(
                task,
                "closed_loop_serializable_transaction",
                "uniform_hot_set",
                "none",
                None,
            )?;
            let expected_mix = format!(
                "txn_reads={},txn_updates={},txn_retries={}",
                json_u64(task, "transaction_reads")?,
                json_u64(task, "transaction_updates")?,
                json_u64(task, "transaction_retries")?
            );
            anyhow::ensure!(
                operation_mix == expected_mix,
                "transaction_contention task.operation_mix must match transaction task fields"
            );
            anyhow::ensure!(
                period == 1,
                "transaction_contention task.operation_mix_period must be 1"
            );
        }
        other => bail!("unknown steady-state workload `{other}`"),
    }

    Ok(())
}

fn validate_task_fixed_shape(
    task: &serde_json::Value,
    scheduler: &str,
    key_selection: &str,
    scramble_function: &str,
    zipfian_exponent: Option<f64>,
) -> Result<()> {
    anyhow::ensure!(
        json_str(task, "operation_mix_scheduler")? == scheduler,
        "task.operation_mix_scheduler must match workload"
    );
    anyhow::ensure!(
        json_str(task, "key_selection")? == key_selection,
        "task.key_selection must match workload"
    );
    anyhow::ensure!(
        json_str(task, "scramble_function")? == scramble_function,
        "task.scramble_function must match workload"
    );
    match (task.get("zipfian_exponent"), zipfian_exponent) {
        (Some(value), Some(expected)) => {
            let actual = value
                .as_f64()
                .context("task.zipfian_exponent must be numeric")?;
            anyhow::ensure!(
                (actual - expected).abs() <= f64::EPSILON,
                "task.zipfian_exponent must match workload"
            );
        }
        (Some(value), None) => {
            anyhow::ensure!(
                value.is_null(),
                "task.zipfian_exponent must be null for this workload"
            );
        }
        (None, Some(_)) => bail!("missing `zipfian_exponent`"),
        (None, None) => {}
    }

    Ok(())
}

fn validate_task_u64_matches_params(
    task: &serde_json::Value,
    params: &serde_json::Value,
    field: &str,
) -> Result<()> {
    let task_value = json_u64(task, field)?;
    let params_value = json_u64(params, field)?;
    anyhow::ensure!(
        task_value == params_value,
        "task.{field} must match params.{field}"
    );

    Ok(())
}

fn validate_task_str_matches_params(
    task: &serde_json::Value,
    params: &serde_json::Value,
    field: &str,
) -> Result<()> {
    let task_value = json_str(task, field)?;
    let params_value = json_str(params, field)?;
    anyhow::ensure!(
        task_value == params_value,
        "task.{field} must match params.{field}"
    );

    Ok(())
}

fn validate_non_idle_throughput_json(
    throughput: &serde_json::Value,
    workload: &str,
    task: &serde_json::Value,
    completed_operations: u64,
) -> Result<()> {
    let window_secs = json_u64(throughput, "window_secs")?;
    anyhow::ensure!(window_secs == 1, "throughput.window_secs must be 1");
    let complete_windows = json_u64(throughput, "complete_windows")?;
    anyhow::ensure!(
        complete_windows > 0,
        "throughput.complete_windows must be positive"
    );
    let operations = json_object(throughput, "operations")?;
    let operations_total =
        validate_rate_window_total_json(operations, "throughput.operations", complete_windows)?;
    anyhow::ensure!(
        operations_total > 0,
        "throughput.operations.total must be greater than zero"
    );
    anyhow::ensure!(
        operations_total <= completed_operations,
        "throughput.operations.total must not exceed validation.completed_operations"
    );

    for field in ["logical_bytes", "read_logical_bytes", "write_logical_bytes"] {
        if let Some(value) = throughput.get(field) {
            validate_rate_window_json(value, &format!("throughput.{field}"), complete_windows)?;
        }
    }

    match workload {
        "point_read_missing_in_range" | "point_read_uniform" | "point_read_zipfian" => {
            let reads_total = require_throughput_rate_window_total(
                throughput,
                workload,
                "reads",
                complete_windows,
            )?;
            ensure_throughput_rate_window_absent(throughput, workload, "writes")?;
            ensure_throughput_rate_window_absent(throughput, workload, "scan_rows")?;
            anyhow::ensure!(
                reads_total == operations_total,
                "{workload} throughput.reads.total must equal throughput.operations.total"
            );
        }
        "range_scan_uniform" => {
            let reads_total = require_throughput_rate_window_total(
                throughput,
                workload,
                "reads",
                complete_windows,
            )?;
            require_throughput_rate_window_total(
                throughput,
                workload,
                "scan_rows",
                complete_windows,
            )?;
            ensure_throughput_rate_window_absent(throughput, workload, "writes")?;
            anyhow::ensure!(
                reads_total == operations_total,
                "range_scan_uniform throughput.reads.total must equal throughput.operations.total"
            );
        }
        "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian" => {
            let reads_total = require_throughput_rate_window_total(
                throughput,
                workload,
                "reads",
                complete_windows,
            )?;
            let writes_total = require_throughput_rate_window_total(
                throughput,
                workload,
                "writes",
                complete_windows,
            )?;
            ensure_throughput_rate_window_absent(throughput, workload, "scan_rows")?;
            let mixed_total = reads_total
                .checked_add(writes_total)
                .context("mixed throughput read/write total overflowed")?;
            anyhow::ensure!(
                mixed_total == operations_total,
                "{workload} throughput.reads.total plus throughput.writes.total must equal throughput.operations.total"
            );
        }
        "sustained_ingest" => {
            let writes_total = require_throughput_rate_window_total(
                throughput,
                workload,
                "writes",
                complete_windows,
            )?;
            ensure_throughput_rate_window_absent(throughput, workload, "reads")?;
            ensure_throughput_rate_window_absent(throughput, workload, "scan_rows")?;
            anyhow::ensure!(
                writes_total == operations_total,
                "sustained_ingest throughput.writes.total must equal throughput.operations.total"
            );
        }
        "transaction_contention" => {
            let reads_total = require_throughput_rate_window_total(
                throughput,
                workload,
                "reads",
                complete_windows,
            )?;
            let writes_total = require_throughput_rate_window_total(
                throughput,
                workload,
                "writes",
                complete_windows,
            )?;
            ensure_throughput_rate_window_absent(throughput, workload, "scan_rows")?;
            let transaction_reads = json_u64(task, "transaction_reads")?;
            let transaction_updates = json_u64(task, "transaction_updates")?;
            let expected_reads = operations_total
                .checked_mul(transaction_reads)
                .context("transaction throughput read total overflowed")?;
            let expected_writes = operations_total
                .checked_mul(transaction_updates)
                .context("transaction throughput write total overflowed")?;
            anyhow::ensure!(
                reads_total == expected_reads,
                "transaction_contention throughput.reads.total must equal operations.total * task.transaction_reads"
            );
            anyhow::ensure!(
                writes_total == expected_writes,
                "transaction_contention throughput.writes.total must equal operations.total * task.transaction_updates"
            );
        }
        other => bail!("unknown steady-state workload `{other}`"),
    }

    Ok(())
}

fn validate_rate_window_total_json(
    rate_window: &serde_json::Value,
    field_name: &str,
    complete_windows: u64,
) -> Result<u64> {
    validate_rate_window_json(rate_window, field_name, complete_windows)?;

    json_u64(rate_window, "total")
}

fn require_throughput_rate_window_total(
    throughput: &serde_json::Value,
    workload: &str,
    field: &str,
    complete_windows: u64,
) -> Result<u64> {
    let value = throughput
        .get(field)
        .with_context(|| format!("{workload} throughput.{field} must be present"))?;

    validate_rate_window_total_json(value, &format!("throughput.{field}"), complete_windows)
}

fn ensure_throughput_rate_window_absent(
    throughput: &serde_json::Value,
    workload: &str,
    field: &str,
) -> Result<()> {
    anyhow::ensure!(
        throughput.get(field).is_none(),
        "{workload} throughput.{field} must be absent"
    );

    Ok(())
}

fn validate_rate_window_json(
    rate_window: &serde_json::Value,
    field_name: &str,
    complete_windows: u64,
) -> Result<()> {
    anyhow::ensure!(rate_window.is_object(), "{field_name} must be an object");
    let total = json_u64(rate_window, "total")?;
    anyhow::ensure!(total > 0, "{field_name}.total must be positive");
    let avg = json_f64(rate_window, "avg_per_sec")?;
    let expected_avg = total as f64 / complete_windows as f64;
    anyhow::ensure!(
        (avg - expected_avg).abs() <= expected_avg.abs().max(1.0) * 1e-9,
        "{field_name}.avg_per_sec must equal total / complete_windows"
    );
    let min = json_f64(rate_window, "min_per_sec")?;
    let p1 = json_f64(rate_window, "p1_per_sec")?;
    let p50 = json_f64(rate_window, "p50_per_sec")?;
    let p95 = json_f64(rate_window, "p95_per_sec")?;
    let p99 = json_f64(rate_window, "p99_per_sec")?;
    let max = json_f64(rate_window, "max_per_sec")?;
    anyhow::ensure!(
        min <= p1 && p1 <= p50 && p50 <= p95 && p95 <= p99 && p99 <= max,
        "{field_name} percentile rates must be ordered"
    );

    Ok(())
}

fn validate_non_idle_latency_json(
    latency: &serde_json::Value,
    selected_operations: u64,
    clients: u64,
) -> Result<()> {
    let sample_every = json_u64(latency, "sample_every")?;
    anyhow::ensure!(sample_every > 0, "latency.sample_every must be positive");
    let samples = json_u64(latency, "samples")?;
    anyhow::ensure!(
        samples > 0,
        "latency.samples must be greater than zero for non-idle measurement rows"
    );
    let unsampled = json_u64(latency, "unsampled_completed_operations")?;
    let accounted_operations = samples
        .checked_add(unsampled)
        .context("latency sample accounting overflowed")?;
    anyhow::ensure!(
        accounted_operations == selected_operations,
        "latency samples plus unsampled operations must match validation.selected_operations"
    );
    let max_samples = max_latency_samples(selected_operations, clients, sample_every)?;
    anyhow::ensure!(
        samples <= max_samples,
        "latency.samples exceeds maximum possible samples for task.clients and latency.sample_every"
    );
    let avg = json_f64(latency, "avg_ms")?;
    let min = json_f64(latency, "min_ms")?;
    let p50 = json_f64(latency, "p50_ms")?;
    let p95 = json_f64(latency, "p95_ms")?;
    let p99 = json_f64(latency, "p99_ms")?;
    let max = json_f64(latency, "max_ms")?;
    anyhow::ensure!(
        min <= p50 && p50 <= p95 && p95 <= p99 && p99 <= max,
        "latency percentile values must be ordered"
    );
    anyhow::ensure!(
        min <= avg && avg <= max,
        "latency.avg_ms must be between latency.min_ms and latency.max_ms"
    );

    Ok(())
}

fn max_latency_samples(selected_operations: u64, clients: u64, sample_every: u64) -> Result<u64> {
    if selected_operations == 0 || clients == 0 {
        return Ok(0);
    }

    let active_clients = clients.min(selected_operations);

    let remaining_operations = selected_operations - active_clients;

    active_clients
        .checked_add(remaining_operations / sample_every)
        .context("maximum latency sample count overflowed")
}

fn validate_counter_snapshots_json(record: &serde_json::Value) -> Result<()> {
    let counter_snapshots = json_object(record, "counter_snapshots")?;
    let before: MeasurementCounters =
        serde_json::from_value(json_object(counter_snapshots, "before")?.clone())
            .context("counter_snapshots.before must match measurement counters schema")?;
    let after: MeasurementCounters =
        serde_json::from_value(json_object(counter_snapshots, "after")?.clone())
            .context("counter_snapshots.after must match measurement counters schema")?;
    validate_monotonic_counter_snapshots(&before, &after)?;
    let counters: MeasurementCounters =
        serde_json::from_value(json_object(record, "counters")?.clone())
            .context("counters must match measurement counters schema")?;
    let expected = collect_counter_delta(&before, &after);
    anyhow::ensure!(
        counters == expected,
        "counters must equal counter_snapshots.after minus counter_snapshots.before"
    );

    Ok(())
}

fn validate_monotonic_counter_snapshots(
    before: &MeasurementCounters,
    after: &MeasurementCounters,
) -> Result<()> {
    ensure_counter_monotonic(
        "block_cache_hit_count",
        before.block_cache_hit_count,
        after.block_cache_hit_count,
    )?;
    ensure_counter_monotonic(
        "block_cache_miss_count",
        before.block_cache_miss_count,
        after.block_cache_miss_count,
    )?;
    ensure_counter_monotonic(
        "block_cache_admitted_count",
        before.block_cache_admitted_count,
        after.block_cache_admitted_count,
    )?;
    ensure_counter_monotonic(
        "block_cache_rejected_count",
        before.block_cache_rejected_count,
        after.block_cache_rejected_count,
    )?;
    ensure_counter_monotonic(
        "block_cache_evicted_count",
        before.block_cache_evicted_count,
        after.block_cache_evicted_count,
    )?;
    ensure_counter_monotonic(
        "wal_commit_groups",
        before.wal_commit_groups,
        after.wal_commit_groups,
    )?;
    ensure_counter_monotonic(
        "wal_commit_solo_groups",
        before.wal_commit_solo_groups,
        after.wal_commit_solo_groups,
    )?;
    ensure_counter_monotonic(
        "wal_commit_buffers",
        before.wal_commit_buffers,
        after.wal_commit_buffers,
    )?;
    ensure_counter_monotonic(
        "wal_commit_bytes",
        before.wal_commit_bytes,
        after.wal_commit_bytes,
    )?;
    ensure_counter_monotonic(
        "value_cache_hit_count",
        before.value_cache_hit_count,
        after.value_cache_hit_count,
    )?;
    ensure_counter_monotonic(
        "value_cache_miss_count",
        before.value_cache_miss_count,
        after.value_cache_miss_count,
    )?;
    ensure_optional_counter_monotonic(
        "vlog_gc_entries_rewritten",
        before.vlog_gc_entries_rewritten,
        after.vlog_gc_entries_rewritten,
    )?;
    ensure_optional_counter_monotonic(
        "vlog_gc_bytes_rewritten",
        before.vlog_gc_bytes_rewritten,
        after.vlog_gc_bytes_rewritten,
    )?;
    ensure_optional_counter_monotonic(
        "vlog_gc_files_processed",
        before.vlog_gc_files_processed,
        after.vlog_gc_files_processed,
    )?;
    ensure_counter_monotonic(
        "compaction_filter_entries_eligible",
        before.compaction_filter_entries_eligible,
        after.compaction_filter_entries_eligible,
    )?;
    ensure_counter_monotonic(
        "compaction_filter_entries_dropped",
        before.compaction_filter_entries_dropped,
        after.compaction_filter_entries_dropped,
    )?;
    ensure_counter_monotonic(
        "compaction_filter_bytes_dropped",
        before.compaction_filter_bytes_dropped,
        after.compaction_filter_bytes_dropped,
    )?;
    ensure_counter_monotonic(
        "parallel_scan_planned_scans",
        before.parallel_scan_planned_scans,
        after.parallel_scan_planned_scans,
    )?;
    ensure_counter_monotonic(
        "parallel_scan_single_shard_fallback_scans",
        before.parallel_scan_single_shard_fallback_scans,
        after.parallel_scan_single_shard_fallback_scans,
    )?;
    ensure_counter_monotonic(
        "parallel_scan_total_shards_planned",
        before.parallel_scan_total_shards_planned,
        after.parallel_scan_total_shards_planned,
    )?;
    ensure_counter_monotonic(
        "parallel_scan_rows_emitted",
        before.parallel_scan_rows_emitted,
        after.parallel_scan_rows_emitted,
    )?;
    ensure_counter_monotonic(
        "parallel_scan_bytes_emitted",
        before.parallel_scan_bytes_emitted,
        after.parallel_scan_bytes_emitted,
    )?;

    Ok(())
}

fn ensure_counter_monotonic(field: &str, before: u64, after: u64) -> Result<()> {
    anyhow::ensure!(
        after >= before,
        "counter_snapshots.{field} must be monotonic"
    );

    Ok(())
}

fn ensure_optional_counter_monotonic(
    field: &str,
    before: Option<u64>,
    after: Option<u64>,
) -> Result<()> {
    if let (Some(before), Some(after)) = (before, after) {
        ensure_counter_monotonic(field, before, after)?;
    }

    Ok(())
}

fn validate_workload_validation_json(
    validation: &serde_json::Value,
    workload: &str,
    task: &serde_json::Value,
) -> Result<()> {
    let read_hits = json_u64(validation, "read_hits")?;
    let read_misses = json_u64(validation, "read_misses")?;
    let selected_operations = json_u64(validation, "selected_operations")?;
    let completed_operations = json_u64(validation, "completed_operations")?;
    let complete_period_operations = json_u64(validation, "complete_period_operations")?;
    let tail_operations = json_u64(validation, "tail_operations")?;
    let tail_gets = json_u64(validation, "tail_gets")?;
    let tail_puts = json_u64(validation, "tail_puts")?;

    if workload != "transaction_contention" {
        let selected_from_periods = complete_period_operations
            .checked_add(tail_operations)
            .context("validation complete-period and tail operation sum overflowed")?;
        anyhow::ensure!(
            selected_from_periods == selected_operations,
            "validation complete-period and tail operations must sum to selected_operations"
        );
        let tail_selected_operations = tail_gets
            .checked_add(tail_puts)
            .context("validation tail get/put operation sum overflowed")?;
        anyhow::ensure!(
            tail_selected_operations == tail_operations,
            "validation tail_gets plus tail_puts must equal tail_operations"
        );
    }

    match workload {
        "idle" => {
            anyhow::ensure!(read_hits == 0, "idle validation.read_hits must be zero");
            anyhow::ensure!(read_misses == 0, "idle validation.read_misses must be zero");
            anyhow::ensure!(
                selected_operations == 0,
                "idle validation.selected_operations must be zero"
            );
            anyhow::ensure!(
                completed_operations == 0,
                "idle validation.completed_operations must be zero"
            );
        }
        "point_read_uniform" | "point_read_zipfian" => {
            anyhow::ensure!(
                read_hits > 0,
                "{workload} validation.read_hits must be positive"
            );
            anyhow::ensure!(
                read_misses == 0,
                "{workload} validation.read_misses must be zero"
            );
            anyhow::ensure!(
                read_hits == completed_operations,
                "{workload} validation.read_hits must equal completed_operations"
            );
            validate_expected_u64(validation, "expected_read_hits", read_hits)?;
            validate_expected_u64(validation, "expected_read_misses", 0)?;
            anyhow::ensure!(
                selected_operations == completed_operations,
                "{workload} selected_operations must equal completed_operations"
            );
        }
        "point_read_missing_in_range" => {
            anyhow::ensure!(
                read_hits == 0,
                "point_read_missing_in_range validation.read_hits must be zero"
            );
            anyhow::ensure!(
                read_misses > 0,
                "point_read_missing_in_range validation.read_misses must be positive"
            );
            anyhow::ensure!(
                read_misses == completed_operations,
                "point_read_missing_in_range validation.read_misses must equal completed_operations"
            );
            validate_expected_u64(validation, "expected_read_hits", 0)?;
            validate_expected_u64(validation, "expected_read_misses", read_misses)?;
            anyhow::ensure!(
                selected_operations == completed_operations,
                "point_read_missing_in_range selected_operations must equal completed_operations"
            );
        }
        "range_scan_uniform" => {
            anyhow::ensure!(
                read_hits == 0,
                "range_scan_uniform validation.read_hits must be zero"
            );
            anyhow::ensure!(
                read_misses == 0,
                "range_scan_uniform validation.read_misses must be zero"
            );
            validate_expected_null(validation, "expected_read_hits")?;
            validate_expected_null(validation, "expected_read_misses")?;
            validate_scan_error_counters(validation, workload)?;
            anyhow::ensure!(
                selected_operations == completed_operations,
                "range_scan_uniform selected_operations must equal completed_operations"
            );
        }
        "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian" => {
            anyhow::ensure!(
                read_misses == 0,
                "{workload} validation.read_misses must be zero"
            );
            validate_expected_u64(validation, "expected_read_hits", read_hits)?;
            validate_expected_u64(validation, "expected_read_misses", 0)?;
            validate_mixed_workload_validation(validation, task, workload)?;
        }
        "sustained_ingest" => {
            anyhow::ensure!(
                read_hits == 0,
                "sustained_ingest validation.read_hits must be zero"
            );
            anyhow::ensure!(
                read_misses == 0,
                "sustained_ingest validation.read_misses must be zero"
            );
            validate_expected_null(validation, "expected_read_hits")?;
            validate_expected_null(validation, "expected_read_misses")?;
            anyhow::ensure!(
                selected_operations == completed_operations,
                "sustained_ingest selected_operations must equal completed_operations"
            );
        }
        "transaction_contention" => {
            anyhow::ensure!(
                read_misses == 0,
                "transaction_contention validation.read_misses must be zero"
            );
            let transaction_attempts = json_u64(validation, "transaction_attempts")?;
            let transaction_commits = json_u64(validation, "transaction_commits")?;
            let transaction_reads = json_u64(task, "transaction_reads")?;
            anyhow::ensure!(
                selected_operations == transaction_attempts,
                "transaction_contention selected_operations must equal transaction_attempts"
            );
            anyhow::ensure!(
                completed_operations == transaction_commits,
                "transaction_contention completed_operations must equal transaction_commits"
            );
            anyhow::ensure!(
                read_hits
                    == completed_operations
                        .checked_mul(transaction_reads)
                        .context("transaction_contention read hit expectation overflowed")?,
                "transaction_contention validation.read_hits must equal completed_operations * task.transaction_reads"
            );
            anyhow::ensure!(
                complete_period_operations == completed_operations,
                "transaction_contention complete_period_operations must equal completed_operations"
            );
            anyhow::ensure!(
                tail_operations == 0 && tail_gets == 0 && tail_puts == 0,
                "transaction_contention tail operation counters must be zero"
            );
            validate_expected_u64(validation, "expected_read_hits", read_hits)?;
            validate_expected_u64(validation, "expected_read_misses", 0)?;
        }
        other => bail!("unknown steady-state workload `{other}`"),
    }

    Ok(())
}

fn validate_scan_error_counters(validation: &serde_json::Value, workload: &str) -> Result<()> {
    for field in ["scan_count_errors", "scan_order_errors", "scan_key_errors"] {
        anyhow::ensure!(
            json_u64(validation, field)? == 0,
            "{workload} validation.{field} must be zero"
        );
    }

    Ok(())
}

fn validate_mixed_workload_validation(
    validation: &serde_json::Value,
    task: &serde_json::Value,
    workload: &str,
) -> Result<()> {
    let period = json_u64(task, "operation_mix_period")?;
    let selected_operations = json_u64(validation, "selected_operations")?;
    let completed_operations = json_u64(validation, "completed_operations")?;
    let read_hits = json_u64(validation, "read_hits")?;
    let complete_period_operations = json_u64(validation, "complete_period_operations")?;
    let tail_operations = json_u64(validation, "tail_operations")?;
    let tail_gets = json_u64(validation, "tail_gets")?;
    let tail_puts = json_u64(validation, "tail_puts")?;
    anyhow::ensure!(
        selected_operations == completed_operations,
        "{workload} selected_operations must equal completed_operations"
    );
    anyhow::ensure!(
        read_hits <= completed_operations,
        "{workload} validation.read_hits must not exceed completed_operations"
    );
    anyhow::ensure!(
        complete_period_operations % period == 0,
        "{workload} complete_period_operations must be a multiple of task.operation_mix_period"
    );
    let clients = json_u64(task, "clients")?;
    let max_tail_operations = clients
        .checked_mul(period.saturating_sub(1))
        .context("maximum mixed tail operation count overflowed")?;
    anyhow::ensure!(
        tail_operations <= max_tail_operations,
        "{workload} tail_operations must not exceed per-client task.operation_mix_period tails"
    );
    let operation_mix = json_str(task, "operation_mix")?;
    let mix = SteadyStateOperationMix::parse(
        operation_mix,
        usize::try_from(period).context("task.operation_mix_period does not fit usize")?,
    )?;
    let complete_periods = complete_period_operations / period;
    let expected_gets = complete_periods
        .checked_mul(mix.get_slots as u64)
        .and_then(|complete_gets| complete_gets.checked_add(tail_gets))
        .context("mixed workload expected get count overflowed")?;
    let expected_puts = complete_periods
        .checked_mul(mix.put_slots as u64)
        .and_then(|complete_puts| complete_puts.checked_add(tail_puts))
        .context("mixed workload expected put count overflowed")?;
    anyhow::ensure!(
        read_hits == expected_gets,
        "{workload} validation.read_hits must match task operation mix and tail_gets"
    );
    anyhow::ensure!(
        completed_operations - read_hits == expected_puts,
        "{workload} inferred put count must match task operation mix and tail_puts"
    );
    let observed_operation_mix = json_str(validation, "observed_operation_mix")?;
    let (observed_get_slots, observed_put_slots) =
        parse_observed_get_put_slots(observed_operation_mix, 1_000_000)?;
    let expected_get_slots =
        ((read_hits as f64 / completed_operations as f64) * 1_000_000.0).round() as u64;
    let expected_put_slots = 1_000_000 - expected_get_slots;
    anyhow::ensure!(
        observed_get_slots == expected_get_slots && observed_put_slots == expected_put_slots,
        "{workload} observed_operation_mix must match observed get/put counts"
    );

    Ok(())
}

fn parse_observed_get_put_slots(spec: &str, period: u64) -> Result<(u64, u64)> {
    let period_usize =
        usize::try_from(period).context("operation mix period does not fit usize")?;
    validate_operation_mix(spec, period_usize)?;
    let mut get_slots = 0u64;
    let mut put_slots = 0u64;
    for entry in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (name, value) = entry
            .split_once('=')
            .with_context(|| format!("invalid --operation-mix entry: {entry}"))?;
        let name = name.trim();
        let ratio: f64 = value
            .trim()
            .parse()
            .with_context(|| format!("invalid operation ratio for {name}"))?;
        let slots = (ratio * period as f64).round() as u64;
        match name {
            "get" => get_slots += slots,
            "put" => put_slots += slots,
            other => bail!("observed mixed operation mix does not support {other}"),
        }
    }
    anyhow::ensure!(
        get_slots + put_slots == period,
        "observed mixed operation mix must contain only get and put ratios"
    );

    Ok((get_slots, put_slots))
}

fn validate_expected_u64(record: &serde_json::Value, field: &str, expected: u64) -> Result<()> {
    anyhow::ensure!(
        json_u64(record, field)? == expected,
        "validation.{field} must match observed workload count"
    );

    Ok(())
}

fn validate_expected_null(record: &serde_json::Value, field: &str) -> Result<()> {
    let value = json_required(record, field)?;
    anyhow::ensure!(
        value.is_null(),
        "validation.{field} must be null for this workload"
    );

    Ok(())
}

fn validate_validation_json(validation: &serde_json::Value) -> Result<()> {
    anyhow::ensure!(
        json_u64(validation, "errors")? == 0,
        "validation.errors must be zero"
    );
    let completed = json_u64(validation, "completed_operations")?;
    let min_completed = json_u64(validation, "min_completed_operations")?;
    anyhow::ensure!(
        completed >= min_completed,
        "validation.completed_operations must be >= min_completed_operations"
    );
    let attempts = json_u64(validation, "transaction_attempts")?;
    let commits = json_u64(validation, "transaction_commits")?;
    let conflicts = json_u64(validation, "transaction_conflicts")?;
    let reconciled_attempts = commits
        .checked_add(conflicts)
        .context("transaction commit/conflict sum overflowed")?;
    anyhow::ensure!(
        attempts == reconciled_attempts,
        "transaction attempts must equal commits plus conflicts"
    );

    Ok(())
}

fn validate_drain_json(drain: &serde_json::Value) -> Result<()> {
    let status = json_str(drain, "background_drain_status")?;
    anyhow::ensure!(
        status != "timed_out",
        "drain.background_drain_status must not be timed_out"
    );

    Ok(())
}

fn validate_golden_manifest_json(manifest: &serde_json::Value) -> Result<()> {
    let manifest: GoldenManifestRecord = serde_json::from_value(manifest.clone())
        .context("golden_manifest must match the golden manifest schema")?;
    anyhow::ensure!(
        manifest.manifest_schema == GOLDEN_MANIFEST_SCHEMA_V1,
        "unsupported golden manifest schema `{}`",
        manifest.manifest_schema
    );
    anyhow::ensure!(
        manifest.settle_status != "timed_out",
        "golden_manifest.settle_status must not be timed_out"
    );
    anyhow::ensure!(
        golden_manifest_digest_matches(&manifest)?,
        "golden_manifest.manifest_digest does not match manifest contents"
    );
    let current_options_hash = engine_options_hash(&manifest.engine_options)?;
    let legacy_options_hash = legacy_engine_options_hash(&manifest.engine_options)?;
    if manifest.engine_options_hash == current_options_hash {
        return Ok(());
    }
    anyhow::ensure!(
        !manifest.engine_options.serializable
            && manifest.engine_options_hash == legacy_options_hash
            && manifest.manifest_digest == legacy_golden_manifest_digest(&manifest)?,
        "golden_manifest.engine_options_hash does not match engine_options"
    );

    Ok(())
}

fn validate_golden_manifest_matches_record(
    manifest: &serde_json::Value,
    record: &serde_json::Value,
) -> Result<()> {
    let manifest: GoldenManifestRecord = serde_json::from_value(manifest.clone())
        .context("golden_manifest must match the golden manifest schema")?;
    let params = json_object(record, "params")?;
    let num = json_u64(params, "num")?;
    anyhow::ensure!(
        num == manifest.key_count as u64,
        "params.num must match golden_manifest.key_count"
    );
    let value_size = json_u64(params, "value_size")?;
    anyhow::ensure!(
        value_size == manifest.value_size as u64,
        "params.value_size must match golden_manifest.value_size"
    );
    let row_options: EngineOptionsRecord =
        serde_json::from_value(json_required(record, "engine_options")?.clone())
            .context("engine_options must match the engine options schema")?;
    anyhow::ensure!(
        row_options == manifest.engine_options,
        "engine_options must match golden_manifest.engine_options"
    );

    Ok(())
}

fn json_required<'a>(record: &'a serde_json::Value, field: &str) -> Result<&'a serde_json::Value> {
    record
        .get(field)
        .with_context(|| format!("missing `{field}`"))
}

fn json_object<'a>(record: &'a serde_json::Value, field: &str) -> Result<&'a serde_json::Value> {
    let value = json_required(record, field)?;
    anyhow::ensure!(value.is_object(), "`{field}` must be an object");

    Ok(value)
}

fn json_str<'a>(record: &'a serde_json::Value, field: &str) -> Result<&'a str> {
    json_required(record, field)?
        .as_str()
        .with_context(|| format!("`{field}` must be a string"))
}

fn json_optional_str<'a>(record: &'a serde_json::Value, field: &str) -> Result<Option<&'a str>> {
    let Some(value) = record.get(field) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }

    value
        .as_str()
        .map(Some)
        .with_context(|| format!("`{field}` must be a string"))
}

fn json_u64(record: &serde_json::Value, field: &str) -> Result<u64> {
    json_required(record, field)?
        .as_u64()
        .with_context(|| format!("`{field}` must be an unsigned integer"))
}

fn json_f64(record: &serde_json::Value, field: &str) -> Result<f64> {
    let value = json_required(record, field)?
        .as_f64()
        .with_context(|| format!("`{field}` must be a number"))?;
    anyhow::ensure!(
        value.is_finite() && value >= 0.0,
        "`{field}` must be a finite non-negative number"
    );

    Ok(value)
}

fn json_bool(record: &serde_json::Value, field: &str) -> Result<bool> {
    json_required(record, field)?
        .as_bool()
        .with_context(|| format!("`{field}` must be a boolean"))
}

fn run_scan(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "scan";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.scan_num, cfg.value_size)?;
    if !matches!(cfg.compaction, CompactionMode::None) {
        engine.force_full_compaction()?;
    }
    let baseline = collect_counters(&engine)?;

    let mut measurements = Vec::new();

    let start = Instant::now();
    let mut count = 0u64;
    let mut iter = engine.scan(Bound::Unbounded, Bound::Unbounded)?;
    while iter.is_valid() {
        count += 1;
        iter.next()?;
    }
    let elapsed = start.elapsed();
    let after_full_scan = collect_counters(&engine)?;
    measurements.push(make_measurement(
        cfg,
        workload,
        "full_scan",
        &options,
        MeasurementParams {
            num: Some(cfg.scan_num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            parallel_scan_max_parallelism: Some(cfg.parallel_scan_max_parallelism),
            parallel_scan_batch_rows: Some(cfg.parallel_scan_batch_rows),
            parallel_scan_batch_bytes: Some(cfg.parallel_scan_batch_bytes),
            parallel_scan_yield_every_rows: Some(cfg.parallel_scan_yield_every_rows),
            parallel_scan_channel_capacity: Some(cfg.parallel_scan_channel_capacity),
            parallel_scan_cache_admission: Some(cfg.parallel_scan_cache_admission.clone()),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            entries: Some(count),
            entries_per_sec: Some(rate(count, elapsed)),
            ..MeasurementResult::default()
        },
        collect_counter_delta(&baseline, &after_full_scan),
    ));

    let hi = cfg.scan_num / 10;
    let start = Instant::now();
    let mut count = 0u64;
    let mut iter = engine.scan(
        Bound::Included(format!("key{:08}", 0).as_bytes()),
        Bound::Excluded(format!("key{:08}", hi).as_bytes()),
    )?;
    while iter.is_valid() {
        count += 1;
        iter.next()?;
    }
    let elapsed = start.elapsed();
    let after_partial_scan = collect_counters(&engine)?;
    measurements.push(make_measurement(
        cfg,
        workload,
        "scan_10pct",
        &options,
        MeasurementParams {
            num: Some(cfg.scan_num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            entries: Some(count),
            entries_per_sec: Some(rate(count, elapsed)),
            ..MeasurementResult::default()
        },
        collect_counter_delta(&after_full_scan, &after_partial_scan),
    ));

    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(measurements)
}

fn run_parallel_scan(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "parallel_scan";
    let path = prepare_path(cfg, workload)?;
    let mut options = cfg.build_options(false, false);
    if !matches!(cfg.compaction, CompactionMode::None) {
        options.compaction_options = CompactionOptions::Simple(SimpleLeveledCompactionOptions {
            size_ratio_percent: 200,
            level0_file_num_compaction_trigger: 2,
            max_levels: 2,
        });
    }
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let batches = 8usize.min(cfg.scan_num.max(1));
    let batch_size = cfg.scan_num.div_ceil(batches);
    let load_start = Instant::now();
    for batch in 0..batches {
        let begin = batch * batch_size;
        let end = (begin + batch_size).min(cfg.scan_num);
        for i in begin..end {
            engine.put(format!("key{:08}", i).as_bytes(), &value)?;
        }
        engine.force_flush()?;
    }
    engine.drain_flush()?;
    let load_elapsed = load_start.elapsed();
    if !matches!(cfg.compaction, CompactionMode::None) {
        engine.force_full_compaction()?;
    }
    let baseline = collect_counters(&engine)?;

    let mut measurements = Vec::new();

    let start = Instant::now();
    let mut sync_count = 0u64;
    let mut iter = engine.scan(Bound::Unbounded, Bound::Unbounded)?;
    while iter.is_valid() {
        sync_count += 1;
        iter.next()?;
    }
    let elapsed = start.elapsed();
    let after_sync_scan = collect_counters(&engine)?;
    measurements.push(make_measurement(
        cfg,
        workload,
        "sync_full_scan",
        &options,
        MeasurementParams {
            num: Some(cfg.scan_num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            entries: Some(sync_count),
            entries_per_sec: Some(rate(sync_count, elapsed)),
            ..MeasurementResult::default()
        },
        collect_counter_delta(&baseline, &after_sync_scan),
    ));

    let start = Instant::now();
    let mut parallel_chunk_count = 0u64;
    let mut chunk_scan = block_on(engine.scan_parallel_async(
        Bound::Unbounded,
        Bound::Unbounded,
        cfg.parallel_scan_options(),
    ))?;
    while let Some(chunk) = block_on(chunk_scan.try_next_chunk())? {
        parallel_chunk_count += chunk.len() as u64;
    }
    let chunk_stats = chunk_scan.stats();
    let max_shard_rows = chunk_stats.shard_stats.iter().map(|s| s.rows).max();
    let min_shard_rows = chunk_stats.shard_stats.iter().map(|s| s.rows).min();
    let max_shard_bytes = chunk_stats.shard_stats.iter().map(|s| s.bytes).max();
    let min_shard_bytes = chunk_stats.shard_stats.iter().map(|s| s.bytes).min();
    let max_shard_elapsed_ms = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.elapsed_us as f64 / 1000.0)
        .reduce(f64::max);
    let min_shard_elapsed_ms = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.elapsed_us as f64 / 1000.0)
        .reduce(f64::min);
    let max_active_iterators = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.max_active_iterators)
        .max();
    let max_shard_block_cache_hits = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.block_cache_hits)
        .max();
    let max_shard_block_cache_misses = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.block_cache_misses)
        .max();
    let max_shard_cache_admitted = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.cache_admitted)
        .max();
    let max_shard_cache_rejected = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.cache_rejected)
        .max();
    let max_shard_cache_evicted = chunk_stats
        .shard_stats
        .iter()
        .map(|s| s.cache_evicted)
        .max();
    let max_shard_block_loads = chunk_stats.shard_stats.iter().map(|s| s.block_loads).max();
    let max_shard_sst_switches = chunk_stats.shard_stats.iter().map(|s| s.sst_switches).max();
    let elapsed = start.elapsed();
    let after_parallel_chunk = collect_counters(&engine)?;
    measurements.push(make_measurement(
        cfg,
        workload,
        "parallel_chunk_full_scan",
        &options,
        MeasurementParams {
            num: Some(cfg.scan_num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            parallel_scan_max_parallelism: Some(cfg.parallel_scan_max_parallelism),
            parallel_scan_batch_rows: Some(cfg.parallel_scan_batch_rows),
            parallel_scan_batch_bytes: Some(cfg.parallel_scan_batch_bytes),
            parallel_scan_yield_every_rows: Some(cfg.parallel_scan_yield_every_rows),
            parallel_scan_channel_capacity: Some(cfg.parallel_scan_channel_capacity),
            parallel_scan_cache_admission: Some(cfg.parallel_scan_cache_admission.clone()),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            entries: Some(parallel_chunk_count),
            entries_per_sec: Some(rate(parallel_chunk_count, elapsed)),
            parallel_scan_planned_shards: Some(chunk_stats.planned_shards),
            parallel_scan_max_shard_rows: max_shard_rows,
            parallel_scan_min_shard_rows: min_shard_rows,
            parallel_scan_max_shard_bytes: max_shard_bytes,
            parallel_scan_min_shard_bytes: min_shard_bytes,
            parallel_scan_max_shard_elapsed_ms: max_shard_elapsed_ms,
            parallel_scan_min_shard_elapsed_ms: min_shard_elapsed_ms,
            parallel_scan_max_active_iterators: max_active_iterators,
            parallel_scan_max_shard_block_cache_hits: max_shard_block_cache_hits,
            parallel_scan_max_shard_block_cache_misses: max_shard_block_cache_misses,
            parallel_scan_max_shard_cache_admitted: max_shard_cache_admitted,
            parallel_scan_max_shard_cache_rejected: max_shard_cache_rejected,
            parallel_scan_max_shard_cache_evicted: max_shard_cache_evicted,
            parallel_scan_max_shard_block_loads: max_shard_block_loads,
            parallel_scan_max_shard_sst_switches: max_shard_sst_switches,
            parallel_scan_coordinator_wait_ms: Some(
                chunk_stats.coordinator_wait_us as f64 / 1000.0,
            ),
            ..MeasurementResult::default()
        },
        collect_counter_delta(&after_sync_scan, &after_parallel_chunk),
    ));

    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(measurements)
}

fn run_concurrent_rw_no_wal(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_concurrent_rw(cfg, "concurrent_rw_no_wal", false)
}

fn run_concurrent_rw_wal(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_concurrent_rw(cfg, "concurrent_rw_wal", true)
}

fn run_concurrent_rw(
    cfg: &HarnessConfig,
    workload: &str,
    wal: bool,
) -> Result<Vec<BenchMeasurement>> {
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(wal, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let stop = Arc::new(AtomicBool::new(false));
    let write_count = Arc::new(AtomicU64::new(0));
    let read_count = Arc::new(AtomicU64::new(0));
    let scan_count = Arc::new(AtomicU64::new(0));
    let mut handles = vec![];

    let value_size = cfg.value_size;
    let num = cfg.num;
    let seed = cfg.seed;
    for t in 0..cfg.threads {
        let eng = engine.clone();
        let stop = stop.clone();
        let wc = write_count.clone();
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed.wrapping_add(t as u64));
            let value = vec![b'x'; value_size];
            let mut local = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("key{:08}", rng.gen_range(0..num as u64));
                if eng.put(key.as_bytes(), &value).is_ok() {
                    local += 1;
                }
            }
            wc.fetch_add(local, Ordering::Relaxed);
        }));
    }

    for t in 0..cfg.readers {
        let eng = engine.clone();
        let stop = stop.clone();
        let rc = read_count.clone();
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed.wrapping_add(1_000 + t as u64));
            let mut local = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("key{:08}", rng.gen_range(0..num as u64));
                let _ = eng.get(key.as_bytes());
                local += 1;
            }
            rc.fetch_add(local, Ordering::Relaxed);
        }));
    }

    {
        let eng = engine.clone();
        let stop = stop.clone();
        let sc = scan_count.clone();
        handles.push(std::thread::spawn(move || {
            let mut local = 0u64;
            while !stop.load(Ordering::Relaxed) {
                if let Ok(mut iter) = eng.scan(Bound::Unbounded, Bound::Unbounded) {
                    while iter.is_valid() {
                        if iter.next().is_err() {
                            break;
                        }
                        local += 1;
                    }
                }
            }
            sc.fetch_add(local, Ordering::Relaxed);
        }));
    }

    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(cfg.duration_secs));
    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("worker thread panicked"))?;
    }
    let elapsed = start.elapsed();

    let writes = write_count.load(Ordering::Relaxed);
    let reads = read_count.load(Ordering::Relaxed);
    let scan_entries = scan_count.load(Ordering::Relaxed);
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "mixed",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            duration_secs: Some(cfg.duration_secs),
            threads: Some(cfg.threads),
            readers: Some(cfg.readers),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            writes: Some(writes),
            writes_per_sec: Some(rate(writes, elapsed)),
            reads: Some(reads),
            reads_per_sec: Some(rate(reads, elapsed)),
            entries: Some(scan_entries),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_wal_throughput(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_throughput";
    let options = cfg.build_options(true, false);
    let mut results = Vec::new();
    let cases = if cfg.num_overridden || cfg.value_size_overridden {
        vec![("seq".to_string(), cfg.num, cfg.value_size)]
    } else {
        vec![
            ("seq_256b".to_string(), 50_000usize, 256usize),
            ("seq_4096b".to_string(), 20_000usize, 4096usize),
        ]
    };
    for (measurement, num_keys, value_size) in cases {
        let path = prepare_path(cfg, &format!("{workload}_{measurement}"))?;
        let engine = KvEngine::open(&path, options.clone())?;
        let value = vec![b'x'; value_size];
        let start = Instant::now();
        for i in 0..num_keys {
            engine.put(format!("key{:08}", i).as_bytes(), &value)?;
        }
        let elapsed = start.elapsed();
        if cfg.profile {
            print_write_profile(&engine, &format!("{workload}_{measurement}"));
        }
        engine.drain_flush()?;
        let counters = collect_counters(&engine)?;
        engine.close()?;
        finalize_path(cfg, &path)?;
        results.push(make_measurement(
            cfg,
            workload,
            measurement,
            &options,
            MeasurementParams {
                num: Some(num_keys),
                value_size: Some(value_size),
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
        ));
    }

    Ok(results)
}

fn resolve_pitr_wal_lane_count(env_override: Option<&str>) -> Result<u8> {
    let Some(raw) = env_override else {
        return Ok(1);
    };
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "TOYKV_WAL_V8_LANES must not be empty");
    let lanes = trimmed.parse::<u8>().with_context(|| {
        format!("TOYKV_WAL_V8_LANES value '{trimmed}' is not a valid lane count")
    })?;
    ensure!(
        (1..=16).contains(&lanes),
        "TOYKV_WAL_V8_LANES must be in 1..=16, got {lanes}"
    );
    Ok(lanes)
}

fn resolve_pitr_wal_lane_count_from_env() -> Result<u8> {
    match std::env::var("TOYKV_WAL_V8_LANES") {
        Ok(value) => resolve_pitr_wal_lane_count(Some(&value)),
        Err(std::env::VarError::NotPresent) => Ok(1),
        Err(std::env::VarError::NotUnicode(_)) => {
            bail!("TOYKV_WAL_V8_LANES must be valid UTF-8")
        }
    }
}

/// Bound the planned PITR commits without relying on FRONTIER coalescing.
fn pitr_workload_limits(cfg: &HarnessConfig, batch_size: usize) -> Result<(u64, u64)> {
    let lane_count = resolve_pitr_wal_lane_count_from_env()?;
    pitr_workload_limits_for_lanes(cfg, batch_size, lane_count)
}

fn pitr_workload_limits_for_lanes(
    cfg: &HarnessConfig,
    batch_size: usize,
    lane_count: u8,
) -> Result<(u64, u64)> {
    const MAX_SEGMENT_BYTES: u64 = 1 << 30;
    ensure!(
        (1..=16).contains(&lane_count),
        "PITR WAL lane count must be in 1..=16, got {lane_count}"
    );
    let segment = if let Some(segment) = cfg.pitr_max_segment_bytes {
        ensure!(
            segment > 0 && segment <= MAX_SEGMENT_BYTES,
            "--pitr-max-segment-bytes must be in 1..={MAX_SEGMENT_BYTES}"
        );
        segment
    } else {
        // V7 wire frames contain 4008 DATA payload bytes after their headers.
        // Budget every commit's DATA frames and one uncoalesced FRONTIER, plus
        // the file header/F0 and one spare DATA/FRONTIER pair. This also bounds v6.
        const FRAME_BYTES: u64 = 4096;
        const DATA_PAYLOAD_BYTES: u64 = 4008;
        let batch_size = effective_wal_batch_size(cfg.num, cfg.threads, batch_size);
        let batch_entries =
            u64::try_from(batch_size).context("PITR workload batch entry count exceeds u64")?;
        // A key, value tag, logical-entry framing, and a logical batch header fit
        // within 128 bytes per entry, including the largest formatted usize key.
        let logical_batch_bytes = u64::try_from(cfg.value_size)
            .context("PITR workload value size exceeds u64")?
            .checked_add(128)
            .and_then(|bytes| bytes.checked_mul(batch_entries))
            .context("PITR workload logical batch size overflow")?;
        let per_batch = logical_batch_bytes
            .div_ceil(DATA_PAYLOAD_BYTES)
            .checked_add(1)
            .and_then(|frames| frames.checked_mul(FRAME_BYTES))
            .context("PITR workload physical batch size overflow")?;
        let written = effective_wal_batch_commit_count(cfg.num, cfg.threads, batch_size)
            .checked_mul(per_batch)
            .context("PITR workload encoded size overflow")?;
        let segment = written
            .checked_add(4 * FRAME_BYTES)
            .context("PITR workload segment size overflow")?
            .max(256 * 1024 * 1024);
        ensure!(
            segment <= MAX_SEGMENT_BYTES,
            "PITR workload requires a {segment}-byte segment, exceeding the 1 GiB WAL limit; reduce --num or --value-size, or use wal_batch_concurrent with a larger --wal-batch-size"
        );
        segment
    };
    let per_lane_total = segment
        .checked_mul(u64::from(lane_count))
        .context("PITR workload segment total overflow")?;
    // Two segments per lane leave room for the recovery workspace plus planned writes.
    let min_budget = per_lane_total
        .checked_mul(2)
        .context("PITR workload minimum unarchived budget overflow")?;
    // Five segments per lane cover retained legacy allocation, v7 source growth,
    // the v8 image and recovery workspace, plus seals and transition headroom.
    let default_budget = per_lane_total
        .checked_mul(5)
        .context("PITR workload unarchived budget overflow")?;
    let budget = if let Some(explicit) = cfg.pitr_max_unarchived_bytes {
        ensure!(
            explicit >= min_budget,
            "--pitr-max-unarchived-bytes ({explicit}) must be at least 2 * segment * lanes ({min_budget})"
        );
        explicit
    } else {
        default_budget
    };

    Ok((segment, budget))
}

#[allow(clippy::too_many_arguments)]
fn pitr_wal_run_info(
    status: &PitrStatus,
    v8_data_backend: Option<&'static str>,
    v8_max_inflight_tickets: Option<usize>,
    v8_header_flags: Option<u16>,
    v8_native_prep_permits: Option<usize>,
    v8_native_direct_tokio_point: Option<bool>,
    v8_native_batch_sequencer: Option<bool>,
    v8_native_batch_sequencer_max: Option<usize>,
    pitr_max_segment_bytes: Option<u64>,
    pitr_max_unarchived_bytes: Option<u64>,
    pitr_wal_lane_count: Option<u8>,
) -> Result<WalRunInfo> {
    let format_version = status
        .active_wal_format_version
        .context("PITR status did not report an Active WAL format")?;
    let io_mode = status
        .active_wal_io_mode
        .context("PITR status did not report an Active WAL I/O mode")?;

    Ok(WalRunInfo {
        format_version,
        io_mode: match io_mode {
            PitrWalIoMode::Leader => "leader",
            PitrWalIoMode::Parallel => "parallel",
        },
        v8_data_backend,
        v8_max_inflight_tickets,
        v8_header_flags,
        v8_native_prep_permits,
        v8_native_direct_tokio_point,
        v8_native_batch_sequencer,
        v8_native_batch_sequencer_max,
        pitr_max_segment_bytes,
        pitr_max_unarchived_bytes,
        pitr_wal_lane_count,
    })
}

/// Bootstrap PITR with capacity for the entire run and keep interval-driven
/// archiving outside the measurement.
fn enable_pitr_for_workload(
    cfg: &HarnessConfig,
    path: &Path,
    options: LsmStorageOptions,
    batch_size: usize,
) -> Result<(Arc<KvEngine>, WalRunInfo)> {
    let requested_format = cfg.pitr_format.unwrap_or(PitrFormatArg::V8);
    let expected_version = requested_format.version();
    ensure!(
        expected_version == 8 || cfg.expected_v8_data_backend.is_none(),
        "--expected-v8-data-backend requires PITR v8"
    );
    let engine = KvEngine::open_with_wal_io_mode(path, options.clone(), cfg.wal_io_mode.into())?;
    let lane_count = resolve_pitr_wal_lane_count_from_env()?;
    let (segment, budget) = pitr_workload_limits_for_lanes(cfg, batch_size, lane_count)?;
    let repository = path.with_extension("pitr-repository");
    let _ = std::fs::remove_dir_all(&repository);
    ensure!(
        matches!(
            engine.create_backup(BackupOptions {
                repository: repository.clone(),
                use_hard_links: false,
            })?,
            CreateBackupOutcome::Committed(_)
        ),
        "repository bootstrap backup was not committed"
    );
    // Keep the entire measured workload in one segment so rotation and archive
    // maintenance do not enter the timed write comparison.
    ensure!(
        matches!(
            engine.enable_pitr(PitrOptions {
                repository: repository.clone(),
                config: PersistedPitrConfig {
                    archive_interval: Duration::from_secs(3600),
                    max_segment_bytes: segment,
                    max_unarchived_bytes: budget,
                    max_source_spool_bytes: budget,
                },
                runtime: PitrRuntimeOptions::default(),
            })?,
            EnablePitrOutcome::Enabled { .. }
        ),
        "PITR enable did not complete"
    );

    if requested_format == PitrFormatArg::V7 {
        // A nonempty v6 source lets the regular, capacity-checked migration
        // path install v7. Setup is outside the measured interval.
        engine.put(b"write-perf-v7-migration-seed", b"setup")?;
        match engine.resume_pitr(&repository)? {
            PitrResumeOutcome::Resumed => {}
            PitrResumeOutcome::ReconciliationRequired(error) => {
                bail!("PITR benchmark setup requires reconciliation: {error:?}");
            }
        }
    }
    #[cfg(target_os = "linux")]
    if requested_format == PitrFormatArg::V8 {
        engine.wait_for_pitr_benchmark_maintenance()?;
    }

    let status = engine.pitr_status(PitrStatusOptions {
        cursor: None,
        page_size: MAX_STATUS_PAGE_SIZE,
    })?;
    let actual = pitr_wal_run_info(
        &status,
        engine.active_v8_data_backend(),
        engine.v8_max_inflight_tickets(),
        engine.active_v8_header_flags(),
        engine.v8_native_preparation_permits(),
        Some(engine.v8_native_direct_tokio_point()),
        Some(engine.v8_native_batch_sequencer()),
        Some(engine.v8_native_batch_sequencer_max()),
        Some(segment),
        Some(budget),
        Some(lane_count),
    )?;
    ensure!(
        actual.format_version == expected_version,
        "requested PITR v{expected_version}, but Active WAL is v{} on {} (v7 migration capacity: {:?})",
        actual.format_version,
        actual.io_mode,
        status
            .v7_migration_capacity
            .map(|capacity| capacity.decision)
    );
    ensure!(
        actual.io_mode == cfg.wal_io_mode.as_str(),
        "requested WAL I/O mode {}, but Active PITR WAL reports {}",
        cfg.wal_io_mode.as_str(),
        actual.io_mode
    );
    if expected_version == 7 {
        ensure!(
            actual.v8_data_backend.is_none(),
            "expected no active V8 DATA backend for PITR v7, but got {:?}",
            actual.v8_data_backend
        );
    } else if expected_version == 8 {
        ensure!(
            actual.io_mode != "parallel" || actual.v8_data_backend.is_some(),
            "active V8 Parallel WAL did not report a DATA backend"
        );
        let env_backend = std::env::var("TOYKV_WAL_V8_DATA_BACKEND")
            .ok()
            .map(|value| match value.trim().to_ascii_lowercase().as_str() {
                "solo-direct" => "solo_direct".to_string(),
                other => other.to_string(),
            });
        let expected_backend = cfg
            .expected_v8_data_backend
            .map(|backend| backend.as_str().to_string())
            .or(env_backend);
        if let Some(expected_backend) = expected_backend {
            ensure!(
                actual.v8_data_backend == Some(expected_backend.as_str()),
                "requested V8 DATA backend {expected_backend}, but Active PITR WAL reports {:?}",
                actual.v8_data_backend
            );
        }
    }

    Ok((engine, actual))
}

fn run_wal_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_concurrent";
    let path = prepare_path(cfg, workload)?;
    let cleanup = CleanupPathOnDrop::new(cfg, &path);
    let options = cfg.build_options(true, false);
    let (engine, wal_run_info) = if cfg.pitr {
        enable_pitr_for_workload(cfg, &path, options.clone(), 1)?
    } else {
        (
            KvEngine::open_with_wal_io_mode(&path, options.clone(), cfg.wal_io_mode.into())?,
            WalRunInfo::v4(cfg.wal_io_mode),
        )
    };
    #[cfg(feature = "bench")]
    {
        engine.reset_write_profile();
        kv_engine_wrapper::wal::mutex_diagnostics::configure(
            cfg.mutex_lock_sample_every.unwrap_or_default(),
        );
        let handoff_trace_cap = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_CAP")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let handoff_trace_skip = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_SKIP")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(20_000);
        engine.configure_sequencer_handoff_trace(handoff_trace_cap, handoff_trace_skip);
        engine.set_mvcc_publication_sample_every(cfg.mvcc_publication_sample_every)?;
        engine.set_commit_order_trace_limit(cfg.commit_order_trace_limit)?;
        engine.set_wal_sync_diagnostics_enabled(
            (cfg.profile || cfg.wal_sync_diagnostics) && wal_run_info.runtime_counters_available(),
        )?;
        engine.set_wal_v8_durability_cycle_trace(
            cfg.wal_durability_cycle_trace && wal_run_info.runtime_counters_available(),
            cfg.wal_durability_cycle_client_sample_every,
        )?;
        engine.set_wal_hol_diagnostics_enabled(cfg.wal_hol_diagnostics)?;
        engine.set_wal_v8_completion_timeline_sample_every(
            cfg.wal_completion_timeline
                .then_some(cfg.wal_completion_timeline_sample_every.unwrap_or(128)),
        )?;
    }
    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let retry_pitr_barrier = cfg.pitr;
    #[cfg(all(feature = "bench", target_os = "linux"))]
    let affinity_capture = bench_cpu_affinity::Capture::new(
        &engine,
        &value,
        retry_pitr_barrier,
        wal_run_info.format_version,
        writer_threads,
        num_keys,
    )?;
    #[cfg(feature = "bench")]
    {
        engine.set_wal_cpu_attribution_sample_every(cfg.wal_cpu_attribution_sample_every)?;
        configure_producer_stage_probe(&engine, cfg)?;
        let progress_ring_enabled = engine
            .benchmark_wal_io_diagnostics()
            .is_some_and(|diagnostics| diagnostics.progress_ring_enabled);
        engine.set_wal_v8_durability_sample_every(effective_wal_v8_durability_sample_every(
            cfg.wal_v8_durability_sample_every,
            cfg.wal_cpu_attribution_sample_every,
            wal_run_info,
            progress_ring_enabled,
        ))?;
    }
    #[cfg(all(feature = "bench", target_os = "linux"))]
    let affinity_enabled = affinity_capture.is_some();
    #[cfg(feature = "bench")]
    let wal_io_start = engine
        .benchmark_wal_io_diagnostics()
        .map(WalIoDiagnosticsRecord::from);
    #[cfg(all(feature = "bench", target_os = "linux"))]
    let affinity_writer_placements = Arc::new(Mutex::new(Vec::new()));
    #[cfg(all(feature = "bench", target_os = "linux"))]
    let affinity_ready = affinity_enabled.then(|| Arc::new(Barrier::new(writer_threads + 1)));
    #[cfg(all(feature = "bench", target_os = "linux"))]
    let affinity_start = affinity_enabled.then(|| Arc::new(Barrier::new(writer_threads + 1)));
    let baseline = collect_counters(&engine)?;
    #[cfg(all(feature = "bench", target_os = "linux"))]
    let mut cpu_start = process_cpu_times();
    #[cfg(not(all(feature = "bench", target_os = "linux")))]
    let cpu_start = process_cpu_times();
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let offered_rate = cfg.offered_rate_ops_per_sec;
    let pacing_origin = Arc::new(std::sync::OnceLock::<Instant>::new());
    let pacing_ready = offered_rate.map(|_| Arc::new(std::sync::Barrier::new(writer_threads + 1)));
    let pacing_start = offered_rate.map(|_| Arc::new(std::sync::Barrier::new(writer_threads + 1)));
    #[cfg(feature = "bench-alloc")]
    let mut alloc_guard = {
        #[cfg(all(feature = "bench", target_os = "linux"))]
        let defer_start = affinity_enabled || pacing_ready.is_some();
        #[cfg(not(all(feature = "bench", target_os = "linux")))]
        let defer_start = pacing_ready.is_some();
        (!defer_start).then(|| alloc_diagnostics::start(cfg.alloc_sample_every.unwrap_or_default()))
    };
    #[cfg(all(feature = "bench", target_os = "linux"))]
    let mut start = Instant::now();
    #[cfg(not(all(feature = "bench", target_os = "linux")))]
    let start = Instant::now();
    let mut handles = vec![];
    for t in 0..writer_threads {
        let eng = engine.clone();
        let val = value.clone();
        let sample_every = cfg.latency_sample_every;
        let pacing_origin = Arc::clone(&pacing_origin);
        let pacing_ready = pacing_ready.as_ref().map(Arc::clone);
        let pacing_start = pacing_start.as_ref().map(Arc::clone);
        #[cfg(all(feature = "bench", target_os = "linux"))]
        let affinity_writer_cpu = affinity_capture
            .as_ref()
            .and_then(|capture| capture.writer_cpu(t));
        #[cfg(all(feature = "bench", target_os = "linux"))]
        let affinity_writer_placements = Arc::clone(&affinity_writer_placements);
        #[cfg(all(feature = "bench", target_os = "linux"))]
        let writer_ready = affinity_ready.as_ref().map(Arc::clone);
        #[cfg(all(feature = "bench", target_os = "linux"))]
        let writer_start = affinity_start.as_ref().map(Arc::clone);
        handles.push(std::thread::spawn(
            move || -> Result<(Vec<u64>, Vec<u64>, Vec<u64>)> {
                #[cfg(all(feature = "bench", target_os = "linux"))]
                if affinity_enabled {
                    match bench_cpu_affinity::place_writer(t, affinity_writer_cpu) {
                        Ok(placement) => affinity_writer_placements.lock().push(placement),
                        Err(error) => {
                            if let (Some(ready), Some(start_gate)) =
                                (writer_ready.as_ref(), writer_start.as_ref())
                            {
                                ready.wait();
                                start_gate.wait();
                            }
                            if let (Some(ready), Some(start_gate)) =
                                (pacing_ready.as_ref(), pacing_start.as_ref())
                            {
                                ready.wait();
                                start_gate.wait();
                            }
                            return Err(error);
                        }
                    }
                }
                #[cfg(all(feature = "bench", target_os = "linux"))]
                if let (Some(ready), Some(start_gate)) = (writer_ready, writer_start) {
                    ready.wait();
                    start_gate.wait();
                }
                if let (Some(ready), Some(start_gate)) = (pacing_ready, pacing_start) {
                    ready.wait();
                    start_gate.wait();
                }
                let thread_ops = per_thread + usize::from(t < remainder);
                let start_idx = t * per_thread + remainder.min(t);
                let mut latency_samples = Vec::new();
                let mut service_samples = Vec::new();
                let mut lag_samples = Vec::new();
                let origin = offered_rate.map(|_| *pacing_origin.get().expect("pacing origin set"));
                for i in 0..thread_ops {
                    let scheduled_at = origin.zip(offered_rate).map(|(t0, rate_ops)| {
                        let global_idx = i * writer_threads + t;
                        let target_secs = global_idx as f64 / rate_ops as f64;
                        let scheduled = t0 + Duration::from_secs_f64(target_secs);
                        while let Some(rem) = scheduled.checked_duration_since(Instant::now()) {
                            if rem > Duration::from_micros(250) {
                                std::thread::sleep(rem - Duration::from_micros(150));
                            } else {
                                std::hint::spin_loop();
                            }
                        }
                        scheduled
                    });
                    let should_sample = sample_every.is_some_and(|every| i.is_multiple_of(every));
                    let service_start = should_sample.then(Instant::now);
                    with_pitr_admission_retry(retry_pitr_barrier, || {
                        eng.put(format!("key{:08}", start_idx + i).as_bytes(), &val)
                    })?;
                    if let Some(op_start) = service_start {
                        let finished = Instant::now();
                        if let Some(scheduled) = scheduled_at {
                            latency_samples.push(
                                finished.saturating_duration_since(scheduled).as_nanos() as u64,
                            );
                            service_samples.push(
                                finished.saturating_duration_since(op_start).as_nanos() as u64,
                            );
                            lag_samples.push(
                                op_start.saturating_duration_since(scheduled).as_nanos() as u64,
                            );
                        } else {
                            latency_samples.push(
                                finished.saturating_duration_since(op_start).as_nanos() as u64,
                            );
                        }
                    }
                }

                Ok((latency_samples, service_samples, lag_samples))
            },
        ));
    }
    #[cfg(all(feature = "bench", target_os = "linux"))]
    if let (Some(ready), Some(start_gate)) = (affinity_ready.as_ref(), affinity_start.as_ref()) {
        ready.wait();
        #[cfg(feature = "bench-alloc")]
        {
            alloc_guard = Some(alloc_diagnostics::start(
                cfg.alloc_sample_every.unwrap_or_default(),
            ));
        }
        cpu_start = process_cpu_times();
        start = Instant::now();
        start_gate.wait();
    }
    if let (Some(ready), Some(start_gate)) = (pacing_ready.as_ref(), pacing_start.as_ref()) {
        ready.wait();
        let now = Instant::now();
        let _ = pacing_origin.set(now);
        #[cfg(all(feature = "bench", target_os = "linux"))]
        if !affinity_enabled {
            #[cfg(feature = "bench-alloc")]
            {
                alloc_guard = Some(alloc_diagnostics::start(
                    cfg.alloc_sample_every.unwrap_or_default(),
                ));
            }
            cpu_start = process_cpu_times();
            start = now;
        }
        #[cfg(all(feature = "bench-alloc", not(target_os = "linux")))]
        {
            alloc_guard = Some(alloc_diagnostics::start(
                cfg.alloc_sample_every.unwrap_or_default(),
            ));
        }
        start_gate.wait();
    }
    let mut latency_samples = Vec::new();
    let mut service_samples = Vec::new();
    let mut lag_samples = Vec::new();
    let mut writer_error = None;
    for handle in handles {
        match handle.join() {
            Ok(Ok((samples, service, lag))) => {
                latency_samples.extend(samples);
                service_samples.extend(service);
                lag_samples.extend(lag);
            }
            Ok(Err(error)) => {
                writer_error.get_or_insert(error);
            }
            Err(_) => {
                writer_error.get_or_insert_with(|| anyhow!("writer thread panicked"));
            }
        }
    }
    if let Some(error) = writer_error {
        let _ = engine.close();
        return Err(error);
    }
    let elapsed = start.elapsed();
    let (process_cpu_user_ms, process_cpu_system_ms) =
        process_cpu_delta(cpu_start, process_cpu_times());
    #[cfg(feature = "bench-alloc")]
    let alloc_diagnostics = alloc_guard.and_then(alloc_diagnostics::AllocDiagnosticsGuard::finish);
    #[cfg(not(feature = "bench-alloc"))]
    let alloc_diagnostics = None;
    #[cfg(feature = "bench")]
    let mutex_lock_diagnostics = kv_engine_wrapper::wal::mutex_diagnostics::snapshot();
    #[cfg(not(feature = "bench"))]
    let mutex_lock_diagnostics = None;
    #[cfg(all(feature = "bench", target_os = "linux"))]
    if let Some(capture) = affinity_capture {
        capture.finish(std::mem::take(&mut *affinity_writer_placements.lock()))?;
    }
    #[cfg(feature = "bench")]
    let wal_pipeline = wal_pipeline_record(
        &engine,
        cfg.profile || cfg.wal_sync_diagnostics,
        cfg.wal_hol_diagnostics,
        cfg.wal_completion_timeline,
        cfg.wal_durability_cycle_trace,
        wal_run_info,
        wal_io_start,
        cfg.wal_cpu_attribution_sample_every,
    )?;
    #[cfg(not(feature = "bench"))]
    let wal_pipeline = None;
    #[cfg(feature = "bench")]
    let wal_v8_digest = wal_v8_digest_record(&engine, wal_run_info);
    #[cfg(not(feature = "bench"))]
    let wal_v8_digest = None;
    if cfg.profile {
        if wal_run_info.runtime_counters_available() {
            print_write_profile(&engine, workload);
        } else if let Some(profile) = &wal_v8_digest {
            print_wal_v8_digest_profile(workload, profile);
        } else {
            eprintln!("{workload}: WAL runtime counters and sync observations are unavailable");
        }
    }
    // With PITR enabled the drain is skipped: a forced freeze rotates the active
    // segment without advancing `active_segment_id`, so the close below refuses the
    // seal as an identity mismatch - issue #342, which has the repro and the code
    // path. The drain is after `elapsed` was taken, so the measured write path is
    // unchanged either way, and it stays in place for every other mode.
    if !cfg.pitr {
        engine.drain_flush()?;
    }
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    cleanup.finalize()?;

    let mut measurement = make_measurement(
        cfg,
        workload,
        "concurrent",
        &options,
        MeasurementParams {
            num: Some(num_keys),
            value_size: Some(cfg.value_size),
            threads: Some(writer_threads),
            seed: Some(cfg.seed),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            wal_format_version: Some(wal_run_info.format_version),
            wal_io_mode: Some(wal_run_info.io_mode),
            v8_data_backend: wal_run_info.v8_data_backend,
            v8_max_inflight_tickets: wal_run_info.v8_max_inflight_tickets,
            v8_header_flags: wal_run_info.v8_header_flags,
            v8_native_prep_permits: wal_run_info.v8_native_prep_permits,
            v8_native_direct_tokio_point: wal_run_info.v8_native_direct_tokio_point,
            v8_native_batch_sequencer: wal_run_info.v8_native_batch_sequencer,
            v8_native_batch_sequencer_max: wal_run_info.v8_native_batch_sequencer_max,
            pitr_max_segment_bytes: wal_run_info.pitr_max_segment_bytes,
            pitr_max_unarchived_bytes: wal_run_info.pitr_max_unarchived_bytes,
            pitr_wal_lane_count: wal_run_info.pitr_wal_lane_count,
            wal_runtime_counters_available: Some(wal_run_info.runtime_counters_available()),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(num_keys as u64),
            ops_per_sec: Some(rate(num_keys as u64, elapsed)),
            process_cpu_user_ms,
            process_cpu_system_ms,
            wal_pipeline,
            wal_v8_digest,
            mutex_lock_diagnostics,
            alloc_diagnostics,
            service_latency: offered_rate
                .and(cfg.latency_sample_every)
                .map(|sample_every| {
                    latency_record(sample_every, num_keys as u64, &service_samples)
                }),
            schedule_lag: offered_rate
                .and(cfg.latency_sample_every)
                .map(|sample_every| latency_record(sample_every, num_keys as u64, &lag_samples)),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.latency = cfg
        .latency_sample_every
        .map(|sample_every| latency_record(sample_every, num_keys as u64, &latency_samples));

    Ok(vec![measurement])
}

fn run_wal_async_point(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_async_point";
    anyhow::ensure!(cfg.tokio_threads > 0, "--tokio-threads must be > 0");
    let path = prepare_path(cfg, workload)?;
    let cleanup = CleanupPathOnDrop::new(cfg, &path);
    let options = cfg.build_options(true, false);
    let (engine, wal_run_info) = if cfg.pitr {
        enable_pitr_for_workload(cfg, &path, options.clone(), 1)?
    } else {
        (
            KvEngine::open_with_wal_io_mode(&path, options.clone(), cfg.wal_io_mode.into())?,
            WalRunInfo::v4(cfg.wal_io_mode),
        )
    };
    #[cfg(feature = "bench-alloc")]
    let alloc_guard;
    #[cfg(feature = "bench")]
    {
        engine.reset_write_profile();
        engine.reset_blocking_executor_stats();
        kv_engine_wrapper::wal::mutex_diagnostics::configure(
            cfg.mutex_lock_sample_every.unwrap_or_default(),
        );
        let handoff_trace_cap = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_CAP")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let handoff_trace_skip = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_SKIP")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(20_000);
        engine.configure_sequencer_handoff_trace(handoff_trace_cap, handoff_trace_skip);
        #[cfg(feature = "bench-alloc")]
        {
            alloc_guard = alloc_diagnostics::start(cfg.alloc_sample_every.unwrap_or_default());
        }
        engine.set_mvcc_publication_sample_every(cfg.mvcc_publication_sample_every)?;
        engine.set_commit_order_trace_limit(cfg.commit_order_trace_limit)?;
        engine.set_wal_sync_diagnostics_enabled(
            (cfg.profile || cfg.wal_sync_diagnostics) && wal_run_info.runtime_counters_available(),
        )?;
        engine.set_wal_v8_durability_cycle_trace(
            cfg.wal_durability_cycle_trace && wal_run_info.runtime_counters_available(),
            cfg.wal_durability_cycle_client_sample_every,
        )?;
        engine.set_wal_hol_diagnostics_enabled(cfg.wal_hol_diagnostics)?;
        engine.set_wal_v8_completion_timeline_sample_every(
            cfg.wal_completion_timeline
                .then_some(cfg.wal_completion_timeline_sample_every.unwrap_or(128)),
        )?;
        engine.set_wal_cpu_attribution_sample_every(cfg.wal_cpu_attribution_sample_every)?;
        configure_producer_stage_probe(&engine, cfg)?;
        let progress_ring_enabled = engine
            .benchmark_wal_io_diagnostics()
            .is_some_and(|diagnostics| diagnostics.progress_ring_enabled);
        engine.set_wal_v8_durability_sample_every(effective_wal_v8_durability_sample_every(
            cfg.wal_v8_durability_sample_every,
            cfg.wal_cpu_attribution_sample_every,
            wal_run_info,
            progress_ring_enabled,
        ))?;
    }
    #[cfg(feature = "bench")]
    let wal_io_start = engine
        .benchmark_wal_io_diagnostics()
        .map(WalIoDiagnosticsRecord::from);

    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let concurrency = cfg.threads;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.tokio_threads)
        .enable_all()
        .build()?;

    let mut baseline = collect_counters(&engine)?;
    let mut cpu_start = process_cpu_times();
    let per_task = num_keys / concurrency;
    let remainder = num_keys % concurrency;
    let (
        elapsed,
        ops_reported,
        latency_total_ops,
        measure_window_ms,
        drain_elapsed_ms,
        ops_total_including_drain,
        ops_completed_in_drain,
        pitr_barrier_retry_count,
        pitr_barrier_retry_wait_ms,
        wal_rotation_retry_count,
        wal_rotation_retry_wait_ms,
        latency_samples,
        cpu_end,
        window_counters,
        rotation_flush_stall,
        wal_pipeline,
        wal_pipeline_includes_drain,
        wal_v8_digest,
    ) = if cfg.timed_steady {
        use std::sync::atomic::AtomicU8;
        const TIMED_OP_RETRY_TIMEOUT: Duration = Duration::from_secs(30);
        const TIMED_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
        #[derive(Default)]
        struct TimedPointTaskResult {
            ops_in_window: u64,
            ops_total: u64,
            barrier_retries: u64,
            barrier_wait_ns: u64,
            rot_retries: u64,
            rot_wait_ns: u64,
            samples: Vec<u64>,
        }
        let phase = Arc::new(AtomicU8::new(0)); // 0=warmup, 1=measure, 2=stop
        let warmup = Duration::from_secs(cfg.warmup_secs);
        let measure = Duration::from_secs(cfg.measurement_secs);
        let (
            window_elapsed,
            drain_elapsed,
            agg,
            cpu_window_end,
            counters_end,
            rfs_snap,
            wp_snap,
            digest_snap,
        ) = runtime.block_on(async {
            let mut tasks = tokio::task::JoinSet::new();
            for t in 0..concurrency {
                let eng = Arc::clone(&engine);
                let val = value.clone();
                let phase = Arc::clone(&phase);
                let sample_every = cfg.latency_sample_every;
                let retry_pitr_barrier = cfg.pitr;
                tasks.spawn(async move {
                    let mut out = TimedPointTaskResult::default();
                    let mut local_seq: u64 = 0;
                    while phase.load(Ordering::Acquire) < 2 {
                        let key_id = (t as u64)
                            .wrapping_mul(1_000_000_000)
                            .wrapping_add(local_seq);
                        local_seq += 1;
                        let key = format!("k_{key_id:019}");
                        let started_phase = phase.load(Ordering::Acquire);
                        if started_phase >= 2 {
                            break;
                        }
                        let op_start = (started_phase == 1)
                            .then_some(sample_every)
                            .flatten()
                            .filter(|every| key_id.is_multiple_of(*every as u64))
                            .map(|_| Instant::now());
                        let retry_deadline = Instant::now() + TIMED_OP_RETRY_TIMEOUT;
                        loop {
                            match eng.put_async(key.as_bytes(), &val).await {
                                Ok(()) => break,
                                Err(error)
                                    if retry_pitr_barrier
                                        && is_pitr_admission_barrier_error(&error) =>
                                {
                                    ensure!(
                                        Instant::now() < retry_deadline,
                                        "timed_steady put_async exceeded {}s PITR barrier retry timeout",
                                        TIMED_OP_RETRY_TIMEOUT.as_secs()
                                    );
                                    let wait_t0 = Instant::now();
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                    if phase.load(Ordering::Acquire) == 1 {
                                        out.barrier_retries += 1;
                                        out.barrier_wait_ns +=
                                            wait_t0.elapsed().as_nanos() as u64;
                                    }
                                }
                                Err(error)
                                    if retry_pitr_barrier
                                        && is_wal_rotation_required_error(&error) =>
                                {
                                    ensure!(
                                        Instant::now() < retry_deadline,
                                        "timed_steady put_async exceeded {}s WAL rotation retry timeout",
                                        TIMED_OP_RETRY_TIMEOUT.as_secs()
                                    );
                                    let wait_t0 = Instant::now();
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                    if phase.load(Ordering::Acquire) == 1 {
                                        out.rot_retries += 1;
                                        out.rot_wait_ns += wait_t0.elapsed().as_nanos() as u64;
                                    }
                                }
                                Err(error) => return Err(error),
                            }
                        }
                        let finished_phase = phase.load(Ordering::Acquire);
                        if started_phase == 1 {
                            out.ops_total += 1;
                            if finished_phase == 1 {
                                out.ops_in_window += 1;
                            }
                            // Always record sampled latency for ops started during the window,
                            // including slow tails that finish during post-deadline drain.
                            if let Some(op_start) = op_start {
                                out.samples.push(op_start.elapsed().as_nanos() as u64);
                            }
                        }
                    }
                    Ok::<_, anyhow::Error>(out)
                });
            }
            if !warmup.is_zero() {
                tokio::time::sleep(warmup).await;
            }
            // Prepare diagnostics and baseline while writers are still in Warmup.
            #[cfg(feature = "bench")]
            let wal_io_start = {
                engine.reset_write_profile_measurements();
                engine
                    .benchmark_wal_io_diagnostics()
                    .map(WalIoDiagnosticsRecord::from)
            };
            baseline = collect_counters(&engine)?;
            cpu_start = process_cpu_times();

            // Open stall window and immediately switch writers into Measure.
            let measure_start = Instant::now();
            #[cfg(feature = "bench")]
            engine.reset_rotation_flush_stall_profile_at(measure_start);
            #[cfg(feature = "bench")]
            let mvcc_async_pub_start = engine.mvcc_async_publication_counters();
            phase.store(1, Ordering::Release);
            if !measure.is_zero() {
                tokio::time::sleep(measure).await;
            }

            // Stop new requests first, then freeze the stall window, then sample CPU/counters.
            phase.store(2, Ordering::Release);
            let measure_end = Instant::now();
            let window_elapsed = measure_end.duration_since(measure_start);
            #[cfg(feature = "bench")]
            engine.freeze_rotation_flush_stall_window_at(measure_end);
            #[cfg(feature = "bench")]
            let mvcc_async_pub_end = engine.mvcc_async_publication_counters();
            #[cfg(feature = "bench")]
            let mvcc_async_pub_delta = mvcc_async_pub_start
                .zip(mvcc_async_pub_end)
                .map(|(start, end)| end.saturating_sub(start));
            let stop_start = measure_end;
            let cpu_window_end = process_cpu_times();
            let counters_end = collect_counters(&engine)?;

            let mut agg = TimedPointTaskResult::default();
            tokio::time::timeout(TIMED_DRAIN_TIMEOUT, async {
                while let Some(joined) = tasks.join_next().await {
                    let part = joined.context("async writer task panicked")??;
                    agg.ops_in_window += part.ops_in_window;
                    agg.ops_total += part.ops_total;
                    agg.barrier_retries += part.barrier_retries;
                    agg.barrier_wait_ns += part.barrier_wait_ns;
                    agg.rot_retries += part.rot_retries;
                    agg.rot_wait_ns += part.rot_wait_ns;
                    agg.samples.extend(part.samples);
                }
                Ok::<_, anyhow::Error>(())
            })
            .await
            .context("timed_steady post-deadline drain timed out")??;
            let drain_elapsed = stop_start.elapsed();

            #[cfg(feature = "bench")]
            let rfs_snap = Some(RotationFlushStallRecord::from(
                engine.rotation_flush_stall_snapshot(),
            ));
            #[cfg(not(feature = "bench"))]
            let rfs_snap: Option<RotationFlushStallRecord> = None;
            #[cfg(feature = "bench")]
            let wp_snap = {
                let mut wp = wal_pipeline_record(
                    &engine,
                    cfg.profile || cfg.wal_sync_diagnostics,
                    cfg.wal_hol_diagnostics,
                    cfg.wal_completion_timeline,
                    cfg.wal_durability_cycle_trace,
                    wal_run_info,
                    wal_io_start,
                    cfg.wal_cpu_attribution_sample_every,
                )?;
                if let Some(pipeline) = wp.as_mut() {
                    let blocking = engine.benchmark_blocking_executor_stats();
                    let avg_active_on_acquire = if blocking.acquisitions > 0 {
                        blocking.active_sum as f64 / blocking.acquisitions as f64
                    } else {
                        0.0
                    };
                    pipeline.blocking_executor = Some(BlockingExecutorRecord {
                        max_blocking: blocking.max_blocking,
                        peak_active: blocking.peak_active,
                        acquisitions: blocking.acquisitions,
                        avg_active_on_acquire,
                    });
                    if let (Some(diag), Some(delta)) = (
                        pipeline.mvcc_publication_diagnostics.as_mut(),
                        mvcc_async_pub_delta,
                    ) {
                        diag.async_counters = delta.into();
                    }
                }
                wp
            };
            #[cfg(not(feature = "bench"))]
            let wp_snap: Option<WalPipelineRecord> = None;
            #[cfg(feature = "bench")]
            let digest_snap = wal_v8_digest_record(&engine, wal_run_info);
            #[cfg(not(feature = "bench"))]
            let digest_snap: Option<WalV8DigestRecord> = None;
            Ok::<_, anyhow::Error>((
                window_elapsed,
                drain_elapsed,
                agg,
                cpu_window_end,
                counters_end,
                rfs_snap,
                wp_snap,
                digest_snap,
            ))
        })?;
        let ops_in_drain = agg.ops_total.saturating_sub(agg.ops_in_window);
        (
            window_elapsed,
            agg.ops_in_window,
            agg.ops_total,
            Some(ms(window_elapsed)),
            Some(ms(drain_elapsed)),
            Some(agg.ops_total),
            Some(ops_in_drain),
            Some(agg.barrier_retries),
            Some(agg.barrier_wait_ns as f64 / 1e6),
            Some(agg.rot_retries),
            Some(agg.rot_wait_ns as f64 / 1e6),
            agg.samples,
            cpu_window_end,
            counters_end,
            rfs_snap,
            wp_snap,
            Some(true),
            digest_snap,
        )
    } else {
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
        })?;
        let elapsed = start.elapsed();
        let cpu_end = process_cpu_times();
        #[cfg(feature = "bench")]
        let rfs_snap = Some(RotationFlushStallRecord::from(
            engine.rotation_flush_stall_snapshot(),
        ));
        #[cfg(not(feature = "bench"))]
        let rfs_snap: Option<RotationFlushStallRecord> = None;
        #[cfg(feature = "bench")]
        let wp_snap = {
            let mut wp = wal_pipeline_record(
                &engine,
                cfg.profile || cfg.wal_sync_diagnostics,
                cfg.wal_hol_diagnostics,
                cfg.wal_completion_timeline,
                cfg.wal_durability_cycle_trace,
                wal_run_info,
                wal_io_start,
                cfg.wal_cpu_attribution_sample_every,
            )?;
            if let Some(pipeline) = wp.as_mut() {
                let blocking = engine.benchmark_blocking_executor_stats();
                let avg_active_on_acquire = if blocking.acquisitions > 0 {
                    blocking.active_sum as f64 / blocking.acquisitions as f64
                } else {
                    0.0
                };
                pipeline.blocking_executor = Some(BlockingExecutorRecord {
                    max_blocking: blocking.max_blocking,
                    peak_active: blocking.peak_active,
                    acquisitions: blocking.acquisitions,
                    avg_active_on_acquire,
                });
            }
            wp
        };
        #[cfg(not(feature = "bench"))]
        let wp_snap: Option<WalPipelineRecord> = None;
        #[cfg(feature = "bench")]
        let digest_snap = wal_v8_digest_record(&engine, wal_run_info);
        #[cfg(not(feature = "bench"))]
        let digest_snap: Option<WalV8DigestRecord> = None;
        if !cfg.pitr {
            engine.drain_flush()?;
        }
        let window_counters = collect_counters(&engine)?;
        (
            elapsed,
            num_keys as u64,
            num_keys as u64,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            latency_samples,
            cpu_end,
            window_counters,
            rfs_snap,
            wp_snap,
            None,
            digest_snap,
        )
    };
    let (process_cpu_user_ms, process_cpu_system_ms) = process_cpu_delta(cpu_start, cpu_end);
    let (voluntary_ctx_switches, involuntary_ctx_switches) =
        process_ctx_switch_delta(cpu_start, cpu_end);

    #[cfg(feature = "bench-alloc")]
    let alloc_diagnostics = alloc_guard.finish();
    #[cfg(not(feature = "bench-alloc"))]
    let alloc_diagnostics = None;
    #[cfg(feature = "bench")]
    let mutex_lock_diagnostics = kv_engine_wrapper::wal::mutex_diagnostics::snapshot();
    #[cfg(not(feature = "bench"))]
    let mutex_lock_diagnostics = None;

    let counters = collect_counter_delta(&baseline, &window_counters);
    runtime.block_on(engine.close_async())?;
    cleanup.finalize()?;

    let mut measurement = make_measurement(
        cfg,
        workload,
        "concurrent_async",
        &options,
        MeasurementParams {
            num: Some(ops_reported as usize),
            value_size: Some(cfg.value_size),
            threads: Some(concurrency),
            seed: Some(cfg.seed),
            latency_sample_every: cfg.latency_sample_every,
            wal_format_version: Some(wal_run_info.format_version),
            wal_io_mode: Some(wal_run_info.io_mode),
            v8_data_backend: wal_run_info.v8_data_backend,
            v8_max_inflight_tickets: wal_run_info.v8_max_inflight_tickets,
            v8_header_flags: wal_run_info.v8_header_flags,
            v8_native_prep_permits: wal_run_info.v8_native_prep_permits,
            v8_native_direct_tokio_point: wal_run_info.v8_native_direct_tokio_point,
            v8_native_batch_sequencer: wal_run_info.v8_native_batch_sequencer,
            v8_native_batch_sequencer_max: wal_run_info.v8_native_batch_sequencer_max,
            pitr_max_segment_bytes: wal_run_info.pitr_max_segment_bytes,
            pitr_max_unarchived_bytes: wal_run_info.pitr_max_unarchived_bytes,
            pitr_wal_lane_count: wal_run_info.pitr_wal_lane_count,
            wal_runtime_counters_available: Some(wal_run_info.runtime_counters_available()),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(ops_reported),
            ops_per_sec: Some(rate(ops_reported, elapsed)),
            process_cpu_user_ms,
            process_cpu_system_ms,
            voluntary_ctx_switches,
            involuntary_ctx_switches,
            wal_pipeline,
            wal_v8_digest,
            mutex_lock_diagnostics,
            alloc_diagnostics,
            measure_window_ms,
            drain_elapsed_ms,
            ops_total_including_drain,
            ops_completed_in_drain,
            pitr_barrier_retry_count,
            pitr_barrier_retry_wait_ms,
            wal_rotation_retry_count,
            wal_rotation_retry_wait_ms,
            rotation_flush_stall,
            wal_pipeline_includes_drain,
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.latency = cfg
        .latency_sample_every
        .map(|sample_every| latency_record(sample_every, latency_total_ops, &latency_samples));

    Ok(vec![measurement])
}

#[derive(Default)]
struct WalWriterResult {
    latency_samples: Vec<u64>,
    #[cfg(feature = "bench")]
    spans: Vec<wal_timeline::RequestSpan>,
}

fn run_wal_batch_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_batch_concurrent";
    let path = prepare_path(cfg, workload)?;
    let cleanup = CleanupPathOnDrop::new(cfg, &path);
    let options = cfg.build_options(true, false);
    let (engine, wal_run_info) = if cfg.pitr {
        enable_pitr_for_workload(cfg, &path, options.clone(), cfg.wal_batch_size)?
    } else {
        (
            KvEngine::open_with_wal_io_mode(&path, options.clone(), cfg.wal_io_mode.into())?,
            WalRunInfo::v4(cfg.wal_io_mode),
        )
    };
    #[cfg(feature = "bench-alloc")]
    let alloc_guard;
    #[cfg(feature = "bench")]
    {
        engine.reset_write_profile();
        kv_engine_wrapper::wal::mutex_diagnostics::configure(
            cfg.mutex_lock_sample_every.unwrap_or_default(),
        );
        let handoff_trace_cap = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_CAP")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let handoff_trace_skip = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_SKIP")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(20_000);
        engine.configure_sequencer_handoff_trace(handoff_trace_cap, handoff_trace_skip);
        #[cfg(feature = "bench-alloc")]
        {
            alloc_guard = alloc_diagnostics::start(cfg.alloc_sample_every.unwrap_or_default());
        }
        engine.set_mvcc_publication_sample_every(cfg.mvcc_publication_sample_every)?;
        engine.set_commit_order_trace_limit(cfg.commit_order_trace_limit)?;
        engine.set_wal_sync_diagnostics_enabled(
            (cfg.profile || cfg.wal_sync_diagnostics) && wal_run_info.runtime_counters_available(),
        )?;
        engine.set_wal_v8_durability_cycle_trace(
            cfg.wal_durability_cycle_trace && wal_run_info.runtime_counters_available(),
            cfg.wal_durability_cycle_client_sample_every,
        )?;
        engine.set_wal_hol_diagnostics_enabled(cfg.wal_hol_diagnostics)?;
        engine.set_wal_v8_completion_timeline_sample_every(
            cfg.wal_completion_timeline
                .then_some(cfg.wal_completion_timeline_sample_every.unwrap_or(128)),
        )?;
        engine.set_wal_cpu_attribution_sample_every(cfg.wal_cpu_attribution_sample_every)?;
        configure_producer_stage_probe(&engine, cfg)?;
        let progress_ring_enabled = engine
            .benchmark_wal_io_diagnostics()
            .is_some_and(|diagnostics| diagnostics.progress_ring_enabled);
        engine.set_wal_v8_durability_sample_every(effective_wal_v8_durability_sample_every(
            cfg.wal_v8_durability_sample_every,
            cfg.wal_cpu_attribution_sample_every,
            wal_run_info,
            progress_ring_enabled,
        ))?;
    }
    #[cfg(feature = "bench")]
    let wal_io_start = engine
        .benchmark_wal_io_diagnostics()
        .map(WalIoDiagnosticsRecord::from);
    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let retry_pitr_barrier = cfg.pitr;
    let baseline = collect_counters(&engine)?;
    #[cfg(feature = "bench")]
    let timeline = wal_timeline::Capture::from_env(engine.clone(), &path)?;
    #[cfg(feature = "bench")]
    let timeline_enabled = timeline.is_some();
    let cpu_start = process_cpu_times();
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let batch_size = effective_wal_batch_size(num_keys, writer_threads, cfg.wal_batch_size);
    let start = Instant::now();
    let mut handles = vec![];
    for t in 0..writer_threads {
        let eng = engine.clone();
        let val = value.clone();
        let sample_every = cfg.latency_sample_every;
        handles.push(std::thread::spawn(move || -> Result<WalWriterResult> {
            let thread_ops = per_thread + usize::from(t < remainder);
            let start_idx = t * per_thread + remainder.min(t);
            let mut next = 0usize;
            let mut batch_index = 0usize;
            let mut latency_samples = Vec::new();
            #[cfg(feature = "bench")]
            let mut spans = if timeline_enabled {
                Vec::with_capacity(thread_ops.div_ceil(batch_size))
            } else {
                Vec::new()
            };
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
                #[cfg(feature = "bench")]
                let request_start = timeline_enabled
                    .then(wal_timeline::monotonic_ns)
                    .transpose()?;
                let sample_start = sample_every
                    .filter(|every| batch_index.is_multiple_of(*every))
                    .map(|_| Instant::now());
                with_pitr_admission_retry(retry_pitr_barrier, || eng.write_batch(&batch))?;
                #[cfg(feature = "bench")]
                if let Some(start_ns) = request_start {
                    spans.push(wal_timeline::RequestSpan {
                        start_ns,
                        end_ns: wal_timeline::monotonic_ns()?,
                        puts: current_batch as u64,
                    });
                }
                if let Some(sample_start) = sample_start {
                    latency_samples.push(sample_start.elapsed().as_nanos() as u64);
                }
                next += current_batch;
                batch_index += 1;
            }

            Ok(WalWriterResult {
                latency_samples,
                #[cfg(feature = "bench")]
                spans,
            })
        }));
    }
    let mut latency_samples = Vec::new();
    #[cfg(feature = "bench")]
    let mut timeline_spans = Vec::new();
    let mut writer_error = None;
    for handle in handles {
        let result = match handle.join() {
            Ok(result) => result,
            Err(_) => Err(anyhow!("writer thread panicked")),
        };
        match result {
            Ok(output) => {
                latency_samples.extend(output.latency_samples);
                #[cfg(feature = "bench")]
                timeline_spans.extend(output.spans);
            }
            Err(error) => {
                writer_error.get_or_insert(error);
            }
        }
    }
    if let Some(error) = writer_error {
        let _ = engine.close();
        return Err(error);
    }
    let elapsed = start.elapsed();
    let (process_cpu_user_ms, process_cpu_system_ms) =
        process_cpu_delta(cpu_start, process_cpu_times());
    #[cfg(feature = "bench-alloc")]
    let alloc_diagnostics = alloc_guard.finish();
    #[cfg(not(feature = "bench-alloc"))]
    let alloc_diagnostics = None;
    #[cfg(feature = "bench")]
    let mutex_lock_diagnostics = kv_engine_wrapper::wal::mutex_diagnostics::snapshot();
    #[cfg(not(feature = "bench"))]
    let mutex_lock_diagnostics = None;
    #[cfg(feature = "bench")]
    let timeline_output = timeline
        .map(|capture| capture.finish(timeline_spans))
        .transpose()?;
    #[cfg(feature = "bench")]
    let wal_pipeline = wal_pipeline_record(
        &engine,
        cfg.profile || cfg.wal_sync_diagnostics,
        cfg.wal_hol_diagnostics,
        cfg.wal_completion_timeline,
        cfg.wal_durability_cycle_trace,
        wal_run_info,
        wal_io_start,
        cfg.wal_cpu_attribution_sample_every,
    )?;
    #[cfg(not(feature = "bench"))]
    let wal_pipeline = None;
    #[cfg(feature = "bench")]
    let wal_v8_digest = wal_v8_digest_record(&engine, wal_run_info);
    #[cfg(not(feature = "bench"))]
    let wal_v8_digest = None;
    if cfg.profile {
        if wal_run_info.runtime_counters_available() {
            print_write_profile(&engine, workload);
        } else if let Some(profile) = &wal_v8_digest {
            print_wal_v8_digest_profile(workload, profile);
        } else {
            eprintln!("{workload}: WAL runtime counters and sync observations are unavailable");
        }
    }
    if !cfg.pitr {
        engine.drain_flush()?;
    }
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    #[cfg(feature = "bench")]
    if let Some(output) = timeline_output {
        output.persist()?;
    }
    cleanup.finalize()?;

    let mut measurement = make_measurement(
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
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            wal_format_version: Some(wal_run_info.format_version),
            wal_io_mode: Some(wal_run_info.io_mode),
            v8_data_backend: wal_run_info.v8_data_backend,
            v8_max_inflight_tickets: wal_run_info.v8_max_inflight_tickets,
            v8_header_flags: wal_run_info.v8_header_flags,
            v8_native_prep_permits: wal_run_info.v8_native_prep_permits,
            v8_native_direct_tokio_point: wal_run_info.v8_native_direct_tokio_point,
            v8_native_batch_sequencer: wal_run_info.v8_native_batch_sequencer,
            v8_native_batch_sequencer_max: wal_run_info.v8_native_batch_sequencer_max,
            pitr_max_segment_bytes: wal_run_info.pitr_max_segment_bytes,
            pitr_max_unarchived_bytes: wal_run_info.pitr_max_unarchived_bytes,
            pitr_wal_lane_count: wal_run_info.pitr_wal_lane_count,
            wal_runtime_counters_available: Some(wal_run_info.runtime_counters_available()),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(num_keys as u64),
            ops_per_sec: Some(rate(num_keys as u64, elapsed)),
            process_cpu_user_ms,
            process_cpu_system_ms,
            wal_pipeline,
            wal_v8_digest,
            mutex_lock_diagnostics,
            alloc_diagnostics,
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.latency = cfg.latency_sample_every.map(|sample_every| {
        let completed_commits =
            effective_wal_batch_commit_count(num_keys, writer_threads, batch_size);

        latency_record(sample_every, completed_commits, &latency_samples)
    });

    Ok(vec![measurement])
}

fn resolved_mixed_batch_threads(cfg: &HarnessConfig) -> usize {
    cfg.mixed_batch_threads
        .unwrap_or(if cfg.threads >= 3 { 2 } else { 1 })
}

fn claim_mixed_entries(
    next_idx: &std::sync::atomic::AtomicUsize,
    total_entries: usize,
    max_count: usize,
) -> Option<(usize, usize)> {
    let mut cur = next_idx.load(std::sync::atomic::Ordering::Relaxed);
    loop {
        if cur >= total_entries {
            return None;
        }
        let count = (total_entries - cur).min(max_count);
        match next_idx.compare_exchange_weak(
            cur,
            cur + count,
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
        ) {
            Ok(_) => return Some((cur, count)),
            Err(observed) => cur = observed,
        }
    }
}

struct MixedWalWorkerOutput {
    is_batch: bool,
    requests: u64,
    entries: u64,
    latency_samples: Vec<u64>,
    #[cfg(feature = "bench")]
    spans: Vec<wal_timeline::RequestSpan>,
}

fn run_wal_mixed_point_batch(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_mixed_point_batch";
    anyhow::ensure!(
        cfg.threads >= 2,
        "wal_mixed_point_batch requires --threads >= 2"
    );
    let batch_threads = resolved_mixed_batch_threads(cfg);
    anyhow::ensure!(
        batch_threads >= 1 && batch_threads < cfg.threads,
        "wal_mixed_point_batch requires 1 <= --mixed-batch-threads < --threads (got mixed_batch_threads={batch_threads}, threads={})",
        cfg.threads
    );
    let point_threads = cfg.threads - batch_threads;
    let batch_size = cfg.wal_batch_size;

    let path = prepare_path(cfg, workload)?;
    let cleanup = CleanupPathOnDrop::new(cfg, &path);
    let options = cfg.build_options(true, false);
    let (engine, wal_run_info) = if cfg.pitr {
        enable_pitr_for_workload(cfg, &path, options.clone(), 1)?
    } else {
        (
            KvEngine::open_with_wal_io_mode(&path, options.clone(), cfg.wal_io_mode.into())?,
            WalRunInfo::v4(cfg.wal_io_mode),
        )
    };
    #[cfg(feature = "bench-alloc")]
    let alloc_guard;
    #[cfg(feature = "bench")]
    {
        engine.reset_write_profile();
        kv_engine_wrapper::wal::mutex_diagnostics::configure(
            cfg.mutex_lock_sample_every.unwrap_or_default(),
        );
        let handoff_trace_cap = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_CAP")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let handoff_trace_skip = std::env::var("TOYKV_BENCH_V8_SEQ_HANDOFF_TRACE_SKIP")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(20_000);
        engine.configure_sequencer_handoff_trace(handoff_trace_cap, handoff_trace_skip);
        #[cfg(feature = "bench-alloc")]
        {
            alloc_guard = alloc_diagnostics::start(cfg.alloc_sample_every.unwrap_or_default());
        }
        engine.set_mvcc_publication_sample_every(cfg.mvcc_publication_sample_every)?;
        engine.set_commit_order_trace_limit(cfg.commit_order_trace_limit)?;
        engine.set_wal_sync_diagnostics_enabled(
            (cfg.profile || cfg.wal_sync_diagnostics) && wal_run_info.runtime_counters_available(),
        )?;
        engine.set_wal_v8_durability_cycle_trace(
            cfg.wal_durability_cycle_trace && wal_run_info.runtime_counters_available(),
            cfg.wal_durability_cycle_client_sample_every,
        )?;
        engine.set_wal_hol_diagnostics_enabled(cfg.wal_hol_diagnostics)?;
        engine.set_wal_v8_completion_timeline_sample_every(
            cfg.wal_completion_timeline
                .then_some(cfg.wal_completion_timeline_sample_every.unwrap_or(128)),
        )?;
        engine.set_wal_cpu_attribution_sample_every(cfg.wal_cpu_attribution_sample_every)?;
        configure_producer_stage_probe(&engine, cfg)?;
        let progress_ring_enabled = engine
            .benchmark_wal_io_diagnostics()
            .is_some_and(|diagnostics| diagnostics.progress_ring_enabled);
        engine.set_wal_v8_durability_sample_every(effective_wal_v8_durability_sample_every(
            cfg.wal_v8_durability_sample_every,
            cfg.wal_cpu_attribution_sample_every,
            wal_run_info,
            progress_ring_enabled,
        ))?;
    }
    #[cfg(feature = "bench")]
    let wal_io_start = engine
        .benchmark_wal_io_diagnostics()
        .map(WalIoDiagnosticsRecord::from);

    let value = vec![b'x'; cfg.value_size];
    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let retry_pitr_barrier = cfg.pitr;
    let baseline = collect_counters(&engine)?;
    #[cfg(feature = "bench")]
    let timeline = wal_timeline::Capture::from_env(engine.clone(), &path)?;
    #[cfg(feature = "bench")]
    let timeline_enabled = timeline.is_some();
    let cpu_start = process_cpu_times();
    let next_idx = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let start_barrier = Arc::new(std::sync::Barrier::new(writer_threads));
    let start = Instant::now();
    let mut handles = Vec::with_capacity(writer_threads);
    for t in 0..writer_threads {
        let is_batch = t >= point_threads;
        let eng = engine.clone();
        let val = value.clone();
        let next_idx = Arc::clone(&next_idx);
        let barrier = Arc::clone(&start_barrier);
        let sample_every = cfg.latency_sample_every;
        handles.push(std::thread::spawn(
            move || -> Result<MixedWalWorkerOutput> {
                barrier.wait();
                let claim_size = if is_batch { batch_size } else { 1 };
                let mut requests = 0u64;
                let mut entries = 0u64;
                let mut latency_samples = Vec::new();
                #[cfg(feature = "bench")]
                let mut spans = Vec::new();
                while let Some((start_idx, count)) =
                    claim_mixed_entries(&next_idx, num_keys, claim_size)
                {
                    #[cfg(feature = "bench")]
                    let request_start = timeline_enabled
                        .then(wal_timeline::monotonic_ns)
                        .transpose()?;
                    let sample_start = sample_every
                        .filter(|every| (requests as usize).is_multiple_of(*every))
                        .map(|_| Instant::now());
                    if is_batch {
                        let mut keys = Vec::with_capacity(count);
                        for i in 0..count {
                            keys.push(format!("key{:08}", start_idx + i).into_bytes());
                        }
                        let batch: Vec<_> = keys
                            .iter()
                            .map(|key| WriteBatchRecord::Put(key.as_slice(), val.as_slice()))
                            .collect();
                        with_pitr_admission_retry(retry_pitr_barrier, || eng.write_batch(&batch))?;
                    } else {
                        let key = format!("key{:08}", start_idx).into_bytes();
                        with_pitr_admission_retry(retry_pitr_barrier, || eng.put(&key, &val))?;
                    }
                    #[cfg(feature = "bench")]
                    if let Some(start_ns) = request_start {
                        spans.push(wal_timeline::RequestSpan {
                            start_ns,
                            end_ns: wal_timeline::monotonic_ns()?,
                            puts: count as u64,
                        });
                    }
                    if let Some(sample_start) = sample_start {
                        latency_samples.push(sample_start.elapsed().as_nanos() as u64);
                    }
                    requests += 1;
                    entries += count as u64;
                }
                Ok(MixedWalWorkerOutput {
                    is_batch,
                    requests,
                    entries,
                    latency_samples,
                    #[cfg(feature = "bench")]
                    spans,
                })
            },
        ));
    }

    let mut point_ops = 0u64;
    let mut batch_requests = 0u64;
    let mut batch_entries = 0u64;
    let mut point_latency_samples = Vec::new();
    let mut batch_latency_samples = Vec::new();
    let mut all_latency_samples = Vec::new();
    #[cfg(feature = "bench")]
    let mut timeline_spans = Vec::new();
    let mut writer_error = None;
    for handle in handles {
        let result = match handle.join() {
            Ok(result) => result,
            Err(_) => Err(anyhow!("writer thread panicked")),
        };
        match result {
            Ok(output) => {
                if output.is_batch {
                    batch_requests += output.requests;
                    batch_entries += output.entries;
                    batch_latency_samples.extend(&output.latency_samples);
                } else {
                    point_ops += output.entries;
                    point_latency_samples.extend(&output.latency_samples);
                }
                all_latency_samples.extend(output.latency_samples);
                #[cfg(feature = "bench")]
                timeline_spans.extend(output.spans);
            }
            Err(error) => {
                writer_error.get_or_insert(error);
            }
        }
    }
    if let Some(error) = writer_error {
        let _ = engine.close();
        return Err(error);
    }
    let elapsed = start.elapsed();
    let (process_cpu_user_ms, process_cpu_system_ms) =
        process_cpu_delta(cpu_start, process_cpu_times());
    #[cfg(feature = "bench-alloc")]
    let alloc_diagnostics = alloc_guard.finish();
    #[cfg(not(feature = "bench-alloc"))]
    let alloc_diagnostics = None;
    #[cfg(feature = "bench")]
    let mutex_lock_diagnostics = kv_engine_wrapper::wal::mutex_diagnostics::snapshot();
    #[cfg(not(feature = "bench"))]
    let mutex_lock_diagnostics = None;
    #[cfg(feature = "bench")]
    let timeline_output = timeline
        .map(|capture| capture.finish(timeline_spans))
        .transpose()?;
    #[cfg(feature = "bench")]
    let wal_pipeline = wal_pipeline_record(
        &engine,
        cfg.profile || cfg.wal_sync_diagnostics,
        cfg.wal_hol_diagnostics,
        cfg.wal_completion_timeline,
        cfg.wal_durability_cycle_trace,
        wal_run_info,
        wal_io_start,
        cfg.wal_cpu_attribution_sample_every,
    )?;
    #[cfg(not(feature = "bench"))]
    let wal_pipeline = None;
    #[cfg(feature = "bench")]
    let wal_v8_digest = wal_v8_digest_record(&engine, wal_run_info);
    #[cfg(not(feature = "bench"))]
    let wal_v8_digest = None;
    if cfg.profile {
        if wal_run_info.runtime_counters_available() {
            print_write_profile(&engine, workload);
        } else if let Some(profile) = &wal_v8_digest {
            print_wal_v8_digest_profile(workload, profile);
        } else {
            eprintln!("{workload}: WAL runtime counters and sync observations are unavailable");
        }
    }
    if !cfg.pitr {
        engine.drain_flush()?;
    }
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    #[cfg(feature = "bench")]
    if let Some(output) = timeline_output {
        output.persist()?;
    }
    cleanup.finalize()?;

    let total_entries = point_ops + batch_entries;
    let total_requests = point_ops + batch_requests;
    let point_latency = cfg
        .latency_sample_every
        .map(|sample_every| latency_record(sample_every, point_ops, &point_latency_samples));
    let batch_latency = cfg
        .latency_sample_every
        .map(|sample_every| latency_record(sample_every, batch_requests, &batch_latency_samples));

    let mut measurement = make_measurement(
        cfg,
        workload,
        format!("mixed_point_{point_threads}_batch_{batch_threads}x{batch_size}"),
        &options,
        MeasurementParams {
            num: Some(num_keys),
            value_size: Some(cfg.value_size),
            batch_size: Some(batch_size),
            threads: Some(writer_threads),
            seed: Some(cfg.seed),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            wal_format_version: Some(wal_run_info.format_version),
            wal_io_mode: Some(wal_run_info.io_mode),
            v8_data_backend: wal_run_info.v8_data_backend,
            v8_max_inflight_tickets: wal_run_info.v8_max_inflight_tickets,
            v8_header_flags: wal_run_info.v8_header_flags,
            v8_native_prep_permits: wal_run_info.v8_native_prep_permits,
            v8_native_direct_tokio_point: wal_run_info.v8_native_direct_tokio_point,
            v8_native_batch_sequencer: wal_run_info.v8_native_batch_sequencer,
            v8_native_batch_sequencer_max: wal_run_info.v8_native_batch_sequencer_max,
            pitr_max_segment_bytes: wal_run_info.pitr_max_segment_bytes,
            pitr_max_unarchived_bytes: wal_run_info.pitr_max_unarchived_bytes,
            pitr_wal_lane_count: wal_run_info.pitr_wal_lane_count,
            wal_runtime_counters_available: Some(wal_run_info.runtime_counters_available()),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(total_entries),
            ops_per_sec: Some(rate(total_entries, elapsed)),
            process_cpu_user_ms,
            process_cpu_system_ms,
            wal_pipeline,
            wal_v8_digest,
            mutex_lock_diagnostics,
            alloc_diagnostics,
            mixed_wal: Some(MixedWalResultRecord {
                point_threads,
                batch_threads,
                batch_size,
                point_ops,
                point_ops_per_sec: rate(point_ops, elapsed),
                point_latency,
                batch_requests,
                batch_entries,
                batch_requests_per_sec: rate(batch_requests, elapsed),
                batch_entries_per_sec: rate(batch_entries, elapsed),
                batch_latency,
            }),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.latency = cfg
        .latency_sample_every
        .map(|sample_every| latency_record(sample_every, total_requests, &all_latency_samples));

    Ok(vec![measurement])
}

fn run_wal_batch_delete_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "wal_batch_delete_concurrent";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(true, false);
    let engine = KvEngine::open(&path, options.clone())?;
    populate_fixed_value(&engine, cfg.num, &vec![b'x'; cfg.value_size])?;
    #[cfg(feature = "bench")]
    if cfg.profile {
        engine.reset_write_profile();
    }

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
                    .map(|key| WriteBatchRecord::Del(key.as_slice()))
                    .collect();
                eng.write_batch(&batch).expect("write_batch delete failed");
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
        format!("concurrent_delete_batch_{batch_size}"),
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
}

fn run_memtable_publish_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_memtable_publish_workload(cfg, "memtable_publish_concurrent", false)
}

fn run_memtable_publish_delete_concurrent(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_memtable_publish_workload(cfg, "memtable_publish_delete_concurrent", true)
}

fn run_memtable_publish_workload(
    cfg: &HarnessConfig,
    workload: &'static str,
    delete_values: bool,
) -> Result<Vec<BenchMeasurement>> {
    let options = cfg.build_options(false, false);
    let memtable = Arc::new(MemTable::create(0, false));
    #[cfg(feature = "bench")]
    {
        memtable.set_write_profile(Arc::new(
            kv_engine_wrapper::mem_table::WriteProfile::default(),
        ))?;
    }

    let num_keys = cfg.num;
    let writer_threads = cfg.threads;
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let batch_size = effective_wal_batch_size(num_keys, writer_threads, cfg.wal_batch_size);
    let value = if delete_values {
        vec![kv_engine_wrapper::vlog::KvKind::Tombstone as u8]
    } else {
        let mut value = Vec::with_capacity(1 + cfg.value_size);
        value.push(kv_engine_wrapper::vlog::KvKind::Inline as u8);
        value.extend(std::iter::repeat_n(b'x', cfg.value_size));
        value
    };

    let start = Instant::now();
    let mut handles = vec![];
    for t in 0..writer_threads {
        let mt = memtable.clone();
        let val = value.clone();
        handles.push(std::thread::spawn(move || -> Result<()> {
            let thread_ops = per_thread + usize::from(t < remainder);
            let start_idx = t * per_thread + remainder.min(t);
            let mut next = 0usize;
            while next < thread_ops {
                let current_batch = (thread_ops - next).min(batch_size);
                let mut keys = Vec::with_capacity(current_batch);
                for i in 0..current_batch {
                    let user_key = format!("key{:08}", start_idx + next + i);
                    keys.push(encode_internal_key(user_key.as_bytes(), 1));
                }
                let batch: Vec<_> = keys
                    .iter()
                    .map(|key| (KeySlice::from_slice(key.as_slice()), val.as_slice()))
                    .collect();
                mt.put_raw_batch_no_wal(&batch)
                    .expect("memtable publish failed");
                next += current_batch;
            }

            Ok(())
        }));
    }
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))??;
    }

    let elapsed = start.elapsed();
    if cfg.profile {
        let snapshot = memtable.write_profile().snapshot();
        print_write_profile_snapshot(&snapshot, workload);
    }

    Ok(vec![make_measurement(
        cfg,
        workload,
        if delete_values {
            format!("concurrent_delete_batch_{batch_size}")
        } else {
            format!("concurrent_batch_{batch_size}")
        },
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
        MeasurementCounters::default(),
    )])
}

fn effective_wal_batch_size(num_keys: usize, writer_threads: usize, requested: usize) -> usize {
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;

    let max_thread_ops = per_thread + usize::from(remainder > 0);

    requested.min(max_thread_ops.max(1))
}

fn effective_wal_batch_commit_count(
    num_keys: usize,
    writer_threads: usize,
    batch_size: usize,
) -> u64 {
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;

    (0..writer_threads)
        .map(|thread| (per_thread + usize::from(thread < remainder)).div_ceil(batch_size) as u64)
        .sum()
}

#[derive(Clone, Copy)]
enum BatchWriteOp {
    Put,
    Delete,
}

#[derive(Clone, Copy)]
struct BatchWritePhase {
    op: BatchWriteOp,
    start_key: usize,
}

fn build_crud_bench_toykv_options(cfg: &HarnessConfig) -> LsmStorageOptions {
    let mut options = cfg.build_options(true, true);
    options.block_size = 64 * 1024;
    options.target_sst_size = 256 << 20;
    options.compaction_options = CompactionOptions::Leveled(LeveledCompactionOptions {
        level0_file_num_compaction_trigger: 2,
        max_levels: 4,
        base_level_size_mb: 128,
        level_size_multiplier: 2,
    });
    if let Some(vlog) = options.value_separation.as_mut() {
        vlog.min_value_size = 4 * 1024;
    }

    options
}

fn run_crud_phase_batch_writes(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "crud_phase_batch_writes";
    let path = prepare_path(cfg, workload)?;
    let options = build_crud_bench_toykv_options(cfg);

    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let batch_size = effective_wal_batch_size(cfg.num, cfg.threads, cfg.wal_batch_size);

    for i in 0..cfg.num {
        engine.put(format!("key{i:08}").as_bytes(), &value)?;
    }
    for i in 0..cfg.num {
        engine.put(format!("key{i:08}").as_bytes(), &value)?;
    }
    for i in 0..cfg.num {
        engine.delete(format!("key{i:08}").as_bytes())?;
    }

    let measurements = vec![
        run_crud_phase_batch_write_measurement(CrudPhaseMeasurement {
            cfg,
            workload,
            measurement: "batch_create_after_crud_phase",
            engine: &engine,
            options: &options,
            value: &value,
            batch_size,
            phase: BatchWritePhase {
                op: BatchWriteOp::Put,
                start_key: cfg.num,
            },
        })?,
        run_crud_phase_batch_write_measurement(CrudPhaseMeasurement {
            cfg,
            workload,
            measurement: "batch_update_after_crud_phase",
            engine: &engine,
            options: &options,
            value: &value,
            batch_size,
            phase: BatchWritePhase {
                op: BatchWriteOp::Put,
                start_key: cfg.num,
            },
        })?,
        run_crud_phase_batch_write_measurement(CrudPhaseMeasurement {
            cfg,
            workload,
            measurement: "batch_delete_after_crud_phase",
            engine: &engine,
            options: &options,
            value: &value,
            batch_size,
            phase: BatchWritePhase {
                op: BatchWriteOp::Delete,
                start_key: cfg.num,
            },
        })?,
    ];

    engine.drain_flush()?;
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(measurements)
}

fn run_crud_bench_batch_create_100(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    const CRUD_BENCH_BATCH_SIZE: usize = 100;
    const CRUD_BENCH_BATCH_ITERATIONS: usize = 250;

    let workload = "crud_bench_batch_create_100";
    let path = prepare_path(cfg, workload)?;
    let options = build_crud_bench_toykv_options(cfg);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = crud_bench_like_payload(cfg.value_size);

    for i in 0..cfg.num {
        let key = ordered_integer_key_bytes(i);
        engine.put(&key, &value)?;
    }
    for i in 0..cfg.num {
        let key = ordered_integer_key_bytes(i);
        engine.put(&key, &value)?;
    }
    for i in 0..cfg.num {
        let key = ordered_integer_key_bytes(i);
        engine.delete(&key)?;
    }

    #[cfg(feature = "bench")]
    if cfg.profile {
        engine.reset_write_profile();
    }
    let baseline = collect_counters(&engine)?;
    let elapsed = run_crud_bench_batch_create_iterations(
        &engine,
        CRUD_BENCH_BATCH_ITERATIONS,
        cfg.threads,
        CRUD_BENCH_BATCH_SIZE,
        cfg.num,
        &value,
    )?;
    if cfg.profile {
        print_write_profile(&engine, "crud_bench_batch_create_100");
    }
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);

    engine.drain_flush()?;
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "batch_create_100",
        &options,
        MeasurementParams {
            num: Some(CRUD_BENCH_BATCH_ITERATIONS),
            value_size: Some(cfg.value_size),
            batch_size: Some(CRUD_BENCH_BATCH_SIZE),
            threads: Some(cfg.threads),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some((CRUD_BENCH_BATCH_ITERATIONS * CRUD_BENCH_BATCH_SIZE) as u64),
            ops_per_sec: Some(rate(
                (CRUD_BENCH_BATCH_ITERATIONS * CRUD_BENCH_BATCH_SIZE) as u64,
                elapsed,
            )),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn crud_bench_like_payload(value_size: usize) -> Vec<u8> {
    let mut value = Vec::with_capacity(value_size.max(1));
    value.push(6);

    value.extend(std::iter::repeat_n(b'x', value_size.saturating_sub(1)));

    value
}

fn ordered_integer_key_bytes(sample_idx: usize) -> [u8; 4] {
    // Matches the external crud-bench ToyKV adapter byte-for-byte; this is not a sortable key
    // encoding.
    (sample_idx as u32 + 1).to_ne_bytes()
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);

    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);

    z ^ (z >> 31)
}

fn steady_state_stream_seed(base_seed: u64, label: u64, client_id: u64) -> u64 {
    splitmix64(splitmix64(splitmix64(base_seed) ^ label) ^ client_id)
}

fn steady_state_loaded_key(id: u64) -> [u8; 20] {
    let mut key = [b'0'; 20];

    key[..8].copy_from_slice(&id.to_be_bytes());

    key
}

fn steady_state_missing_key(id: u64) -> [u8; 20] {
    let mut key = steady_state_loaded_key(id);

    key[19] = b'1';

    key
}

#[derive(Clone, Copy)]
enum SteadyStateOperation {
    Get,
    Put,
}

#[derive(Clone, Copy)]
enum SteadyStateWindowPhase {
    Warmup,
    Measurement,
}

impl SteadyStateWindowPhase {
    fn stream_label(self) -> u64 {
        match self {
            Self::Warmup => STEADY_STATE_WARMUP_STREAM_LABEL,
            Self::Measurement => STEADY_STATE_MEASUREMENT_STREAM_LABEL,
        }
    }
}

#[derive(Debug)]
struct SteadyStateOperationMix {
    period: usize,
    get_slots: usize,
    put_slots: usize,
}

impl SteadyStateOperationMix {
    fn parse(spec: &str, period: usize) -> Result<Self> {
        validate_operation_mix(spec, period)?;
        let mut get_slots = None;
        let mut put_slots = None;
        for entry in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (name, value) = entry
                .split_once('=')
                .with_context(|| format!("invalid --operation-mix entry: {entry}"))?;
            let name = name.trim();
            let ratio: f64 = value
                .trim()
                .parse()
                .with_context(|| format!("invalid operation ratio for {name}"))?;
            let slots = (ratio * period as f64).round() as usize;
            match name {
                "get" => get_slots = Some(slots),
                "put" => put_slots = Some(slots),
                other => bail!(
                    "mixed steady-state workloads support only get and put in --operation-mix, got {other}"
                ),
            }
        }

        let get_slots = get_slots.unwrap_or(0);
        let put_slots = put_slots.unwrap_or(0);
        anyhow::ensure!(
            get_slots + put_slots == period,
            "--operation-mix slots must fill --operation-mix-period"
        );
        anyhow::ensure!(
            get_slots > 0 && put_slots > 0,
            "mixed steady-state workloads require non-zero get and put ratios"
        );

        Ok(Self {
            period,
            get_slots,
            put_slots,
        })
    }

    fn shuffled_schedule(&self, seed: u64, client_id: usize) -> Vec<SteadyStateOperation> {
        let mut schedule = Vec::with_capacity(self.period);
        schedule.extend(std::iter::repeat_n(
            SteadyStateOperation::Get,
            self.get_slots,
        ));
        schedule.extend(std::iter::repeat_n(
            SteadyStateOperation::Put,
            self.put_slots,
        ));
        let mut rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
            seed,
            STEADY_STATE_OPERATION_STREAM_LABEL,
            client_id as u64,
        ));

        schedule.shuffle(&mut rng);

        schedule
    }

    fn validate_complete_periods(&self, selected_gets: u64, selected_puts: u64) -> Result<()> {
        let complete_periods = (selected_gets + selected_puts) / self.period as u64;
        let expected_gets = complete_periods * self.get_slots as u64;
        let expected_puts = complete_periods * self.put_slots as u64;
        anyhow::ensure!(
            selected_gets == expected_gets,
            "selected get operations violate complete-period mix: expected {}, got {}",
            expected_gets,
            selected_gets
        );
        anyhow::ensure!(
            selected_puts == expected_puts,
            "selected put operations violate complete-period mix: expected {}, got {}",
            expected_puts,
            selected_puts
        );

        Ok(())
    }
}

struct ZipfianSampler {
    cdf: Vec<f64>,
}

impl ZipfianSampler {
    fn new(record_count: usize, exponent: f64) -> Result<Self> {
        anyhow::ensure!(record_count > 0, "zipfian sampler requires records");
        anyhow::ensure!(
            exponent.is_finite() && exponent > 0.0,
            "zipfian exponent must be finite and positive"
        );
        let mut cdf = Vec::with_capacity(record_count);

        let mut total = 0.0;
        for rank in 1..=record_count {
            total += 1.0 / (rank as f64).powf(exponent);
            cdf.push(total);
        }
        for cumulative in &mut cdf {
            *cumulative /= total;
        }
        if let Some(last) = cdf.last_mut() {
            *last = 1.0;
        }

        Ok(Self { cdf })
    }

    fn sample(&self, rng: &mut ChaCha12Rng) -> u64 {
        let needle = rng.gen_range(0.0..1.0);
        let rank = match self.cdf.binary_search_by(|probe| probe.total_cmp(&needle)) {
            Ok(idx) | Err(idx) => idx,
        } as u64;

        splitmix64(rank) % self.cdf.len() as u64
    }
}

#[derive(Clone)]
enum SteadyStateKeySelector {
    Uniform { record_count: u64 },
    UniformMissingInRange { record_count: u64 },
    ScrambledZipfian { sampler: Arc<ZipfianSampler> },
}

impl SteadyStateKeySelector {
    fn uniform(record_count: usize) -> Self {
        Self::Uniform {
            record_count: record_count as u64,
        }
    }

    fn uniform_missing_in_range(record_count: usize) -> Self {
        Self::UniformMissingInRange {
            record_count: record_count as u64,
        }
    }

    fn scrambled_zipfian(record_count: usize) -> Result<Self> {
        Ok(Self::ScrambledZipfian {
            sampler: Arc::new(ZipfianSampler::new(
                record_count,
                STEADY_STATE_ZIPFIAN_EXPONENT,
            )?),
        })
    }

    fn sample(&self, rng: &mut ChaCha12Rng) -> u64 {
        match self {
            Self::Uniform { record_count } | Self::UniformMissingInRange { record_count } => {
                rng.gen_range(0..*record_count)
            }
            Self::ScrambledZipfian { sampler } => sampler.sample(rng),
        }
    }

    fn key(&self, rng: &mut ChaCha12Rng) -> [u8; 20] {
        let id = self.sample(rng);

        match self {
            Self::UniformMissingInRange { .. } => steady_state_missing_key(id),
            Self::Uniform { .. } | Self::ScrambledZipfian { .. } => steady_state_loaded_key(id),
        }
    }
}

#[derive(Default)]
struct SteadyStateWindowStats {
    reads: u64,
    writes: u64,
    scans: u64,
    scan_rows: u64,
    scan_count_errors: u64,
    scan_order_errors: u64,
    scan_key_errors: u64,
    transaction_attempts: u64,
    transaction_commits: u64,
    transaction_conflicts: u64,
    transaction_errors: u64,
    read_hits: u64,
    read_misses: u64,
    selected_gets: u64,
    selected_puts: u64,
    selected_operations: u64,
    completed_operations: u64,
    complete_period_gets: u64,
    complete_period_puts: u64,
    complete_period_operations: u64,
    tail_gets: u64,
    tail_puts: u64,
    tail_operations: u64,
    latency_samples_ns: Vec<u64>,
    rate_windows: Vec<SteadyStateRateWindow>,
}

impl SteadyStateWindowStats {
    fn merge(&mut self, other: Self) {
        self.reads += other.reads;
        self.writes += other.writes;
        self.scans += other.scans;
        self.scan_rows += other.scan_rows;
        self.scan_count_errors += other.scan_count_errors;
        self.scan_order_errors += other.scan_order_errors;
        self.scan_key_errors += other.scan_key_errors;
        self.transaction_attempts += other.transaction_attempts;
        self.transaction_commits += other.transaction_commits;
        self.transaction_conflicts += other.transaction_conflicts;
        self.transaction_errors += other.transaction_errors;
        self.read_hits += other.read_hits;
        self.read_misses += other.read_misses;
        self.selected_gets += other.selected_gets;
        self.selected_puts += other.selected_puts;
        self.selected_operations += other.selected_operations;
        self.completed_operations += other.completed_operations;
        self.complete_period_gets += other.complete_period_gets;
        self.complete_period_puts += other.complete_period_puts;
        self.complete_period_operations += other.complete_period_operations;
        self.tail_gets += other.tail_gets;
        self.tail_puts += other.tail_puts;
        self.tail_operations += other.tail_operations;

        self.latency_samples_ns.extend(other.latency_samples_ns);
        if self.rate_windows.len() < other.rate_windows.len() {
            self.rate_windows
                .resize(other.rate_windows.len(), SteadyStateRateWindow::default());
        }

        for (idx, other_window) in other.rate_windows.into_iter().enumerate() {
            self.rate_windows[idx].merge(other_window);
        }
    }
}

#[derive(Clone, Default)]
struct SteadyStateRateWindow {
    operations: u64,
    reads: u64,
    writes: u64,
    logical_bytes: u64,
    read_logical_bytes: u64,
    write_logical_bytes: u64,
    scan_rows: u64,
}

impl SteadyStateRateWindow {
    fn merge(&mut self, other: Self) {
        self.operations += other.operations;
        self.reads += other.reads;
        self.writes += other.writes;
        self.logical_bytes += other.logical_bytes;
        self.read_logical_bytes += other.read_logical_bytes;
        self.write_logical_bytes += other.write_logical_bytes;
        self.scan_rows += other.scan_rows;
    }
}

fn new_steady_state_rate_windows(duration: Duration) -> Vec<SteadyStateRateWindow> {
    vec![SteadyStateRateWindow::default(); duration.as_secs() as usize]
}

fn record_steady_state_rate_window(
    windows: &mut [SteadyStateRateWindow],
    bucket: usize,
    delta: SteadyStateRateWindow,
) {
    if let Some(window) = windows.get_mut(bucket) {
        window.merge(delta);
    }
}

fn wait_for_steady_state_window_start(
    start_barrier: &Barrier,
    window_start: &Mutex<Option<Instant>>,
) -> Instant {
    start_barrier.wait();

    (*window_start.lock()).expect("steady-state window start set before worker release")
}

fn release_steady_state_workers(start_barrier: &Barrier, window_start: &Mutex<Option<Instant>>) {
    *window_start.lock() = Some(Instant::now());
    start_barrier.wait();
}

fn run_steady_state_read_window(
    engine: &Arc<KvEngine>,
    cfg: &HarnessConfig,
    selector: SteadyStateKeySelector,
    duration: Duration,
    phase: SteadyStateWindowPhase,
    sample_latency: bool,
) -> Result<SteadyStateWindowStats> {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(cfg.clients + 1));
    let window_start = Arc::new(Mutex::new(None));
    let mut handles = Vec::with_capacity(cfg.clients);
    for client_id in 0..cfg.clients {
        let eng = engine.clone();
        let stop = stop.clone();
        let selector = selector.clone();
        let start_barrier = start_barrier.clone();
        let window_start = window_start.clone();
        let latency_sample_every = cfg.latency_sample_every.filter(|_| sample_latency);
        let seed = steady_state_stream_seed(cfg.seed, phase.stream_label(), client_id as u64);
        handles.push(std::thread::spawn(
            move || -> Result<SteadyStateWindowStats> {
                let mut key_rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
                    seed,
                    STEADY_STATE_KEY_STREAM_LABEL,
                    0,
                ));
                let mut stats = SteadyStateWindowStats {
                    rate_windows: new_steady_state_rate_windows(duration),
                    ..SteadyStateWindowStats::default()
                };
                let window_start =
                    wait_for_steady_state_window_start(&start_barrier, &window_start);
                while !stop.load(Ordering::Relaxed) {
                    let rate_window_bucket = window_start.elapsed().as_secs() as usize;
                    let key = selector.key(&mut key_rng);
                    let should_sample = latency_sample_every.is_some_and(|sample_every| {
                        stats
                            .selected_operations
                            .is_multiple_of(sample_every as u64)
                    });
                    let op_start = should_sample.then(Instant::now);
                    let value = eng.get(&key)?;
                    let logical_bytes = key.len() as u64
                        + value.as_ref().map(|value| value.len() as u64).unwrap_or(0);
                    match value {
                        Some(_) => stats.read_hits += 1,
                        None => stats.read_misses += 1,
                    }
                    stats.reads += 1;
                    stats.selected_gets += 1;
                    stats.selected_operations += 1;
                    stats.completed_operations += 1;
                    if let Some(op_start) = op_start {
                        stats
                            .latency_samples_ns
                            .push(op_start.elapsed().as_nanos() as u64);
                    }
                    record_steady_state_rate_window(
                        &mut stats.rate_windows,
                        rate_window_bucket,
                        SteadyStateRateWindow {
                            operations: 1,
                            reads: 1,
                            logical_bytes,
                            read_logical_bytes: logical_bytes,
                            ..SteadyStateRateWindow::default()
                        },
                    );
                }
                stats.complete_period_gets = stats.selected_gets;
                stats.complete_period_puts = 0;
                stats.complete_period_operations = stats.selected_operations;

                Ok(stats)
            },
        ));
    }

    release_steady_state_workers(&start_barrier, &window_start);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut stats = SteadyStateWindowStats::default();
    for handle in handles {
        let worker = handle
            .join()
            .map_err(|_| anyhow!("steady-state read worker thread panicked"))??;
        stats.merge(worker);
    }

    Ok(stats)
}

fn run_steady_state_scan_window(
    engine: &Arc<KvEngine>,
    cfg: &HarnessConfig,
    duration: Duration,
    phase: SteadyStateWindowPhase,
    sample_latency: bool,
) -> Result<SteadyStateWindowStats> {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(cfg.clients + 1));
    let window_start = Arc::new(Mutex::new(None));
    let mut handles = Vec::with_capacity(cfg.clients);
    for client_id in 0..cfg.clients {
        let eng = engine.clone();
        let stop = stop.clone();
        let start_barrier = start_barrier.clone();
        let window_start = window_start.clone();
        let record_count = cfg.num as u64;
        let scan_limit = cfg.scan_limit;
        let latency_sample_every = cfg.latency_sample_every.filter(|_| sample_latency);
        let seed = steady_state_stream_seed(cfg.seed, phase.stream_label(), client_id as u64);
        handles.push(std::thread::spawn(
            move || -> Result<SteadyStateWindowStats> {
                let mut key_rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
                    seed,
                    STEADY_STATE_KEY_STREAM_LABEL,
                    0,
                ));
                let mut stats = SteadyStateWindowStats {
                    rate_windows: new_steady_state_rate_windows(duration),
                    ..SteadyStateWindowStats::default()
                };
                let window_start =
                    wait_for_steady_state_window_start(&start_barrier, &window_start);
                let mut previous_key = Vec::with_capacity(20);
                while !stop.load(Ordering::Relaxed) {
                    let rate_window_bucket = window_start.elapsed().as_secs() as usize;
                    let start_id = key_rng.gen_range(0..record_count);
                    let start_key = steady_state_loaded_key(start_id);
                    let expected_rows = scan_limit.min((record_count - start_id) as usize);
                    let should_sample = latency_sample_every.is_some_and(|sample_every| {
                        stats
                            .selected_operations
                            .is_multiple_of(sample_every as u64)
                    });
                    let op_start = should_sample.then(Instant::now);

                    let mut rows = 0usize;
                    let mut logical_bytes = 0u64;
                    previous_key.clear();
                    let mut iter = eng.scan(Bound::Included(&start_key), Bound::Unbounded)?;
                    while iter.is_valid() && rows < scan_limit {
                        let key = iter.key();
                        logical_bytes += key.len() as u64 + iter.value().len() as u64;
                        let expected_key = steady_state_loaded_key(start_id + rows as u64);
                        if key != expected_key.as_slice() {
                            stats.scan_key_errors += 1;
                        }
                        if rows > 0 && previous_key.as_slice() >= key {
                            stats.scan_order_errors += 1;
                        }
                        previous_key.clear();
                        previous_key.extend_from_slice(key);
                        rows += 1;
                        iter.next()?;
                    }

                    if rows != expected_rows {
                        stats.scan_count_errors += 1;
                    }
                    stats.scans += 1;
                    stats.scan_rows += rows as u64;
                    stats.reads += 1;
                    stats.selected_operations += 1;
                    stats.completed_operations += 1;
                    if let Some(op_start) = op_start {
                        stats
                            .latency_samples_ns
                            .push(op_start.elapsed().as_nanos() as u64);
                    }
                    record_steady_state_rate_window(
                        &mut stats.rate_windows,
                        rate_window_bucket,
                        SteadyStateRateWindow {
                            operations: 1,
                            reads: 1,
                            logical_bytes,
                            read_logical_bytes: logical_bytes,
                            scan_rows: rows as u64,
                            ..SteadyStateRateWindow::default()
                        },
                    );
                }
                stats.complete_period_gets = 0;
                stats.complete_period_puts = 0;
                stats.complete_period_operations = stats.selected_operations;

                Ok(stats)
            },
        ));
    }

    release_steady_state_workers(&start_barrier, &window_start);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut stats = SteadyStateWindowStats::default();
    for handle in handles {
        let worker = handle
            .join()
            .map_err(|_| anyhow!("steady-state scan worker thread panicked"))??;
        stats.merge(worker);
    }

    Ok(stats)
}

fn run_steady_state_ingest_window(
    engine: &Arc<KvEngine>,
    cfg: &HarnessConfig,
    next_key_id: &Arc<AtomicU64>,
    operation_mix_period: usize,
    duration: Duration,
    phase: SteadyStateWindowPhase,
    sample_latency: bool,
) -> Result<SteadyStateWindowStats> {
    debug_assert!(operation_mix_period > 0);
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(cfg.clients + 1));
    let window_start = Arc::new(Mutex::new(None));
    let mut handles = Vec::with_capacity(cfg.clients);
    for client_id in 0..cfg.clients {
        let eng = engine.clone();
        let stop = stop.clone();
        let next_key_id = next_key_id.clone();
        let start_barrier = start_barrier.clone();
        let window_start = window_start.clone();
        let value_size = cfg.value_size;
        let latency_sample_every = cfg.latency_sample_every.filter(|_| sample_latency);
        let seed = steady_state_stream_seed(cfg.seed, phase.stream_label(), client_id as u64);
        let operation_mix_period = operation_mix_period as u64;
        handles.push(std::thread::spawn(
            move || -> Result<SteadyStateWindowStats> {
                let mut value_rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
                    seed,
                    STEADY_STATE_VALUE_STREAM_LABEL,
                    0,
                ));
                let mut value = vec![0u8; value_size];
                let mut stats = SteadyStateWindowStats {
                    rate_windows: new_steady_state_rate_windows(duration),
                    ..SteadyStateWindowStats::default()
                };
                let window_start =
                    wait_for_steady_state_window_start(&start_barrier, &window_start);
                while !stop.load(Ordering::Relaxed) {
                    let rate_window_bucket = window_start.elapsed().as_secs() as usize;
                    let key_id = next_key_id.fetch_add(1, Ordering::Relaxed);
                    let key = steady_state_loaded_key(key_id);
                    let should_sample = latency_sample_every.is_some_and(|sample_every| {
                        stats
                            .selected_operations
                            .is_multiple_of(sample_every as u64)
                    });
                    let op_start = should_sample.then(Instant::now);

                    value_rng.fill_bytes(&mut value);
                    eng.put(&key, &value)?;
                    stats.selected_puts += 1;
                    stats.writes += 1;
                    stats.selected_operations += 1;
                    stats.completed_operations += 1;
                    if let Some(op_start) = op_start {
                        stats
                            .latency_samples_ns
                            .push(op_start.elapsed().as_nanos() as u64);
                    }
                    record_steady_state_rate_window(
                        &mut stats.rate_windows,
                        rate_window_bucket,
                        SteadyStateRateWindow {
                            operations: 1,
                            writes: 1,
                            logical_bytes: key.len() as u64 + value.len() as u64,
                            write_logical_bytes: key.len() as u64 + value.len() as u64,
                            ..SteadyStateRateWindow::default()
                        },
                    );
                }
                let complete_period_operations =
                    stats.selected_operations / operation_mix_period * operation_mix_period;
                stats.complete_period_puts = complete_period_operations;
                stats.complete_period_operations = complete_period_operations;
                stats.tail_puts = stats.selected_puts - complete_period_operations;
                stats.tail_operations = stats.selected_operations - complete_period_operations;

                Ok(stats)
            },
        ));
    }

    release_steady_state_workers(&start_barrier, &window_start);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut stats = SteadyStateWindowStats::default();
    for handle in handles {
        let worker = handle
            .join()
            .map_err(|_| anyhow!("steady-state ingest worker thread panicked"))??;
        stats.merge(worker);
    }

    Ok(stats)
}

fn run_steady_state_mixed_window(
    engine: &Arc<KvEngine>,
    cfg: &HarnessConfig,
    mix: &SteadyStateOperationMix,
    sampler: Arc<ZipfianSampler>,
    duration: Duration,
    phase: SteadyStateWindowPhase,
    sample_latency: bool,
) -> Result<SteadyStateWindowStats> {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(cfg.clients + 1));
    let window_start = Arc::new(Mutex::new(None));
    let mut handles = Vec::with_capacity(cfg.clients);
    for client_id in 0..cfg.clients {
        let eng = engine.clone();
        let stop = stop.clone();
        let sampler = sampler.clone();
        let start_barrier = start_barrier.clone();
        let window_start = window_start.clone();
        let schedule = mix.shuffled_schedule(cfg.seed, client_id);
        let period = mix.period;
        let get_slots = mix.get_slots;
        let put_slots = mix.put_slots;
        let value_size = cfg.value_size;
        let latency_sample_every = cfg.latency_sample_every.filter(|_| sample_latency);
        let seed = steady_state_stream_seed(cfg.seed, phase.stream_label(), client_id as u64);
        handles.push(std::thread::spawn(
            move || -> Result<SteadyStateWindowStats> {
                let mut key_rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
                    seed,
                    STEADY_STATE_KEY_STREAM_LABEL,
                    0,
                ));
                let mut value_rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
                    seed,
                    STEADY_STATE_VALUE_STREAM_LABEL,
                    0,
                ));
                let mut value = vec![0u8; value_size];
                let mut stats = SteadyStateWindowStats {
                    rate_windows: new_steady_state_rate_windows(duration),
                    ..SteadyStateWindowStats::default()
                };
                let window_start =
                    wait_for_steady_state_window_start(&start_barrier, &window_start);
                let mut schedule_idx = 0usize;
                while !stop.load(Ordering::Relaxed) {
                    let rate_window_bucket = window_start.elapsed().as_secs() as usize;
                    let operation = schedule[schedule_idx];
                    schedule_idx = (schedule_idx + 1) % schedule.len();
                    let key = steady_state_loaded_key(sampler.sample(&mut key_rng));
                    let should_sample = latency_sample_every.is_some_and(|sample_every| {
                        stats
                            .selected_operations
                            .is_multiple_of(sample_every as u64)
                    });
                    let op_start = should_sample.then(Instant::now);
                    match operation {
                        SteadyStateOperation::Get => {
                            stats.selected_gets += 1;
                            let value = eng.get(&key)?;
                            let logical_bytes = key.len() as u64
                                + value.as_ref().map(|value| value.len() as u64).unwrap_or(0);
                            match value {
                                Some(_) => stats.read_hits += 1,
                                None => stats.read_misses += 1,
                            }
                            stats.reads += 1;
                            record_steady_state_rate_window(
                                &mut stats.rate_windows,
                                rate_window_bucket,
                                SteadyStateRateWindow {
                                    operations: 1,
                                    reads: 1,
                                    logical_bytes,
                                    read_logical_bytes: logical_bytes,
                                    ..SteadyStateRateWindow::default()
                                },
                            );
                        }
                        SteadyStateOperation::Put => {
                            stats.selected_puts += 1;
                            value_rng.fill_bytes(&mut value);
                            eng.put(&key, &value)?;
                            stats.writes += 1;
                            record_steady_state_rate_window(
                                &mut stats.rate_windows,
                                rate_window_bucket,
                                SteadyStateRateWindow {
                                    operations: 1,
                                    writes: 1,
                                    logical_bytes: key.len() as u64 + value.len() as u64,
                                    write_logical_bytes: key.len() as u64 + value.len() as u64,
                                    ..SteadyStateRateWindow::default()
                                },
                            );
                        }
                    }
                    stats.selected_operations += 1;
                    stats.completed_operations += 1;
                    if let Some(op_start) = op_start {
                        stats
                            .latency_samples_ns
                            .push(op_start.elapsed().as_nanos() as u64);
                    }
                }
                let complete_periods = stats.selected_operations / period as u64;
                let tail_operations = stats.selected_operations % period as u64;
                let tail_gets = schedule
                    .iter()
                    .take(tail_operations as usize)
                    .filter(|operation| matches!(operation, SteadyStateOperation::Get))
                    .count() as u64;
                let tail_puts = tail_operations - tail_gets;
                let expected_gets = complete_periods * get_slots as u64 + tail_gets;
                let expected_puts = complete_periods * put_slots as u64 + tail_puts;
                anyhow::ensure!(
                    stats.selected_gets == expected_gets,
                    "client {} selected {} gets, expected {} from complete periods plus tail",
                    client_id,
                    stats.selected_gets,
                    expected_gets
                );
                anyhow::ensure!(
                    stats.selected_puts == expected_puts,
                    "client {} selected {} puts, expected {} from complete periods plus tail",
                    client_id,
                    stats.selected_puts,
                    expected_puts
                );
                stats.complete_period_gets = complete_periods * get_slots as u64;
                stats.complete_period_puts = complete_periods * put_slots as u64;
                stats.complete_period_operations = complete_periods * period as u64;
                stats.tail_gets = tail_gets;
                stats.tail_puts = tail_puts;
                stats.tail_operations = tail_operations;

                Ok(stats)
            },
        ));
    }

    release_steady_state_workers(&start_barrier, &window_start);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut stats = SteadyStateWindowStats::default();
    for handle in handles {
        let worker = handle
            .join()
            .map_err(|_| anyhow!("steady-state worker thread panicked"))??;
        stats.merge(worker);
    }

    Ok(stats)
}

fn is_serializable_conflict(error: &anyhow::Error) -> bool {
    error.to_string().contains("serializable conflict:")
}

fn run_steady_state_transaction_window(
    engine: &Arc<KvEngine>,
    cfg: &HarnessConfig,
    duration: Duration,
    phase: SteadyStateWindowPhase,
    sample_latency: bool,
) -> Result<SteadyStateWindowStats> {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(cfg.clients + 1));
    let window_start = Arc::new(Mutex::new(None));
    let mut handles = Vec::with_capacity(cfg.clients);
    for client_id in 0..cfg.clients {
        let eng = engine.clone();
        let stop = stop.clone();
        let start_barrier = start_barrier.clone();
        let window_start = window_start.clone();
        let hot_set = cfg.transaction_hot_set as u64;
        let transaction_reads = cfg.transaction_reads;
        let transaction_updates = cfg.transaction_updates;
        let transaction_retries = cfg.transaction_retries;
        let value_size = cfg.value_size;
        let latency_sample_every = cfg.latency_sample_every.filter(|_| sample_latency);
        let seed = steady_state_stream_seed(cfg.seed, phase.stream_label(), client_id as u64);
        handles.push(std::thread::spawn(
            move || -> Result<SteadyStateWindowStats> {
                let mut key_rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
                    seed,
                    STEADY_STATE_KEY_STREAM_LABEL,
                    0,
                ));
                let mut value_rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
                    seed,
                    STEADY_STATE_VALUE_STREAM_LABEL,
                    0,
                ));
                let mut operations = Vec::with_capacity(transaction_reads + transaction_updates);
                let mut value = vec![0u8; value_size];
                let mut stats = SteadyStateWindowStats {
                    rate_windows: new_steady_state_rate_windows(duration),
                    ..SteadyStateWindowStats::default()
                };
                let window_start =
                    wait_for_steady_state_window_start(&start_barrier, &window_start);
                while !stop.load(Ordering::Relaxed) {
                    let mut retries_left = transaction_retries;
                    loop {
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        let rate_window_bucket = window_start.elapsed().as_secs() as usize;
                        let should_sample = latency_sample_every.is_some_and(|sample_every| {
                            stats
                                .selected_operations
                                .is_multiple_of(sample_every as u64)
                        });
                        let op_start = should_sample.then(Instant::now);
                        operations.clear();
                        operations.extend(std::iter::repeat_n(
                            SteadyStateOperation::Get,
                            transaction_reads,
                        ));
                        operations.extend(std::iter::repeat_n(
                            SteadyStateOperation::Put,
                            transaction_updates,
                        ));
                        operations.shuffle(&mut value_rng);

                        let txn = eng.new_txn()?;
                        let mut read_hits = 0u64;
                        let mut read_misses = 0u64;
                        let mut writes = 0u64;
                        let mut logical_bytes = 0u64;
                        for operation in &operations {
                            let key = steady_state_loaded_key(key_rng.gen_range(0..hot_set));
                            match operation {
                                SteadyStateOperation::Get => {
                                    let value = txn.get(&key)?;
                                    logical_bytes += key.len() as u64
                                        + value
                                            .as_ref()
                                            .map(|value| value.len() as u64)
                                            .unwrap_or(0);
                                    if value.is_some() {
                                        read_hits += 1;
                                    } else {
                                        read_misses += 1;
                                    }
                                }
                                SteadyStateOperation::Put => {
                                    value_rng.fill_bytes(&mut value);
                                    txn.put(&key, &value)?;
                                    logical_bytes += key.len() as u64 + value.len() as u64;
                                    writes += 1;
                                }
                            }
                        }

                        stats.transaction_attempts += 1;
                        stats.selected_operations += 1;
                        let should_retry = match txn.commit() {
                            Ok(()) => {
                                stats.transaction_commits += 1;
                                stats.completed_operations += 1;
                                stats.reads += read_hits + read_misses;
                                stats.read_hits += read_hits;
                                stats.read_misses += read_misses;
                                stats.writes += writes;
                                record_steady_state_rate_window(
                                    &mut stats.rate_windows,
                                    rate_window_bucket,
                                    SteadyStateRateWindow {
                                        operations: 1,
                                        reads: read_hits + read_misses,
                                        writes,
                                        logical_bytes,
                                        read_logical_bytes: read_hits * (20 + value_size as u64),
                                        write_logical_bytes: writes * (20 + value_size as u64),
                                        ..SteadyStateRateWindow::default()
                                    },
                                );
                                false
                            }
                            Err(error) if is_serializable_conflict(&error) => {
                                stats.transaction_conflicts += 1;
                                retries_left > 0
                            }
                            Err(error) => {
                                stats.transaction_errors += 1;
                                return Err(error.context("transaction_contention commit failed"));
                            }
                        };
                        if let Some(op_start) = op_start {
                            stats
                                .latency_samples_ns
                                .push(op_start.elapsed().as_nanos() as u64);
                        }
                        if should_retry {
                            retries_left -= 1;
                        } else {
                            break;
                        }
                    }
                }
                stats.selected_gets = stats.reads;
                stats.selected_puts = stats.writes;
                stats.complete_period_gets = stats.reads;
                stats.complete_period_puts = stats.writes;
                stats.complete_period_operations = stats.completed_operations;

                Ok(stats)
            },
        ));
    }

    release_steady_state_workers(&start_barrier, &window_start);
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut stats = SteadyStateWindowStats::default();
    for handle in handles {
        let worker = handle
            .join()
            .map_err(|_| anyhow!("steady-state transaction worker thread panicked"))??;
        stats.merge(worker);
    }

    Ok(stats)
}

fn latency_record(
    sample_every: usize,
    completed_operations: u64,
    samples_ns: &[u64],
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

    let mut sorted = samples_ns.to_vec();
    sorted.sort_unstable();

    let sum: u128 = sorted.iter().map(|sample| *sample as u128).sum();

    LatencyRecord {
        sample_every,
        samples: sorted.len() as u64,
        unsampled_completed_operations: completed_operations.saturating_sub(sorted.len() as u64),
        avg_ms: Some((sum as f64 / sorted.len() as f64) / 1_000_000.0),
        min_ms: sorted.first().map(|sample| *sample as f64 / 1_000_000.0),
        p50_ms: Some(percentile_latency_ms(&sorted, 0.50)),
        p95_ms: Some(percentile_latency_ms(&sorted, 0.95)),
        p99_ms: Some(percentile_latency_ms(&sorted, 0.99)),
        p999_ms: Some(percentile_latency_ms(&sorted, 0.999)),
        max_ms: sorted.last().map(|sample| *sample as f64 / 1_000_000.0),
    }
}

fn throughput_record(stats: &SteadyStateWindowStats) -> Option<ThroughputRecord> {
    if stats.rate_windows.is_empty() {
        return None;
    }

    Some(ThroughputRecord {
        window_secs: 1,
        complete_windows: stats.rate_windows.len() as u64,
        operations: rate_window_record(stats.rate_windows.iter().map(|window| window.operations)),
        reads: rate_window_record(stats.rate_windows.iter().map(|window| window.reads)),
        writes: rate_window_record(stats.rate_windows.iter().map(|window| window.writes)),
        logical_bytes: rate_window_record(
            stats.rate_windows.iter().map(|window| window.logical_bytes),
        ),
        read_logical_bytes: rate_window_record(
            stats
                .rate_windows
                .iter()
                .map(|window| window.read_logical_bytes),
        ),
        write_logical_bytes: rate_window_record(
            stats
                .rate_windows
                .iter()
                .map(|window| window.write_logical_bytes),
        ),
        scan_rows: rate_window_record(stats.rate_windows.iter().map(|window| window.scan_rows)),
    })
}

fn rate_window_record(values: impl Iterator<Item = u64>) -> Option<RateWindowRecord> {
    let mut sorted: Vec<_> = values.collect();
    let total: u64 = sorted.iter().sum();
    if total == 0 {
        return None;
    }

    sorted.sort_unstable();

    let len = sorted.len();

    Some(RateWindowRecord {
        total,
        avg_per_sec: total as f64 / len as f64,
        p1_per_sec: percentile_rate(&sorted, 0.01),
        p50_per_sec: percentile_rate(&sorted, 0.50),
        p95_per_sec: percentile_rate(&sorted, 0.95),
        p99_per_sec: percentile_rate(&sorted, 0.99),
        min_per_sec: sorted[0] as f64,
        max_per_sec: sorted[len - 1] as f64,
    })
}

fn percentile_rate(sorted_values: &[u64], percentile: f64) -> f64 {
    debug_assert!(!sorted_values.is_empty());

    let idx = ((sorted_values.len() - 1) as f64 * percentile).round() as usize;

    sorted_values[idx] as f64
}

fn percentile_latency_ms(sorted_samples_ns: &[u64], percentile: f64) -> f64 {
    debug_assert!(!sorted_samples_ns.is_empty());

    let idx = ((sorted_samples_ns.len() - 1) as f64 * percentile).round() as usize;

    sorted_samples_ns[idx] as f64 / 1_000_000.0
}

fn steady_state_task_record(
    cfg: &HarnessConfig,
    operation_mix: impl Into<String>,
    operation_mix_period: usize,
    operation_mix_scheduler: &'static str,
    key_selection: &'static str,
    zipfian_exponent: Option<f64>,
) -> SteadyStateTaskRecord {
    SteadyStateTaskRecord {
        clients: cfg.clients,
        warmup_secs: cfg.warmup_secs,
        measurement_secs: cfg.measurement_secs,
        operation_mix: operation_mix.into(),
        operation_mix_period,
        operation_mix_scheduler,
        key_selection,
        scan_limit: cfg.scan_limit,
        seed: cfg.seed,
        rng_algorithm: "ChaCha12Rng",
        rng_crate_version: RAND_CHACHA_VERSION,
        seed_derivation: STEADY_STATE_SEED_VERSION,
        scramble_function: zipfian_exponent
            .map(|_| "splitmix64(rank) % record_count")
            .unwrap_or("none"),
        zipfian_exponent,
        key_format: "be_u64_plus_ascii_zero_padding_20b",
        transaction_hot_set: None,
        transaction_reads: None,
        transaction_updates: None,
        transaction_retries: None,
        transaction_conflict_latency: None,
    }
}

fn steady_state_validation_record(
    stats: &SteadyStateWindowStats,
    observed_operation_mix: String,
) -> ValidationRecord {
    ValidationRecord {
        errors: stats.scan_count_errors
            + stats.scan_order_errors
            + stats.scan_key_errors
            + stats.transaction_errors,
        read_hits: stats.read_hits,
        read_misses: stats.read_misses,
        expected_read_hits: Some(stats.reads),
        expected_read_misses: Some(0),
        observed_operation_mix,
        scan_count_errors: stats.scan_count_errors,
        scan_order_errors: stats.scan_order_errors,
        scan_key_errors: stats.scan_key_errors,
        transaction_attempts: stats.transaction_attempts,
        transaction_commits: stats.transaction_commits,
        transaction_conflicts: stats.transaction_conflicts,
        selected_operations: stats.selected_operations,
        completed_operations: stats.completed_operations,
        min_completed_operations: 1,
        complete_period_operations: stats.complete_period_operations,
        tail_operations: stats.tail_operations,
        tail_gets: stats.tail_gets,
        tail_puts: stats.tail_puts,
    }
}

fn steady_state_drain_record(flush_drain: Duration) -> DrainRecord {
    DrainRecord {
        flush_drain_ms: ms(flush_drain),
        background_drain_ms: None,
        background_drain_status: "not_requested",
    }
}

fn validate_range_scan_window(workload: &str, stats: &SteadyStateWindowStats) -> Result<()> {
    anyhow::ensure!(
        stats.scan_count_errors == 0,
        "{workload} saw {} scan count validation errors",
        stats.scan_count_errors
    );
    anyhow::ensure!(
        stats.scan_order_errors == 0,
        "{workload} saw {} scan order validation errors",
        stats.scan_order_errors
    );
    anyhow::ensure!(
        stats.scan_key_errors == 0,
        "{workload} saw {} scan key validation errors",
        stats.scan_key_errors
    );

    Ok(())
}

fn run_crud_bench_batch_create_iterations(
    engine: &Arc<KvEngine>,
    iterations: usize,
    writer_threads: usize,
    batch_size: usize,
    start_key: usize,
    value: &[u8],
) -> Result<Duration> {
    let next_iteration = Arc::new(AtomicUsize::new(0));
    let start = Instant::now();

    let mut handles = vec![];
    for _ in 0..writer_threads {
        let eng = engine.clone();
        let val = value.to_vec();
        let next = next_iteration.clone();
        handles.push(std::thread::spawn(move || {
            loop {
                let iteration = next.fetch_add(1, Ordering::Relaxed);
                if iteration >= iterations {
                    break;
                }
                let mut keys = Vec::with_capacity(batch_size);
                for offset in 0..batch_size {
                    keys.push(ordered_integer_key_bytes(
                        start_key + iteration * batch_size + offset,
                    ));
                }
                let batch: Vec<_> = keys
                    .iter()
                    .map(|key| WriteBatchRecord::Put(key.as_slice(), val.as_slice()))
                    .collect();
                eng.write_batch(&batch).expect("write_batch failed");
            }
        }));
    }
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))?;
    }

    Ok(start.elapsed())
}

struct CrudPhaseMeasurement<'a> {
    cfg: &'a HarnessConfig,
    workload: &'a str,
    measurement: &'a str,
    engine: &'a Arc<KvEngine>,
    options: &'a LsmStorageOptions,
    value: &'a [u8],
    batch_size: usize,
    phase: BatchWritePhase,
}

fn run_crud_phase_batch_write_measurement(
    input: CrudPhaseMeasurement<'_>,
) -> Result<BenchMeasurement> {
    let cfg = input.cfg;
    #[cfg(feature = "bench")]
    if cfg.profile {
        input.engine.reset_write_profile();
    }
    let baseline = collect_counters(input.engine)?;
    let elapsed = run_concurrent_batch_write_phase(
        input.engine,
        cfg.num,
        cfg.threads,
        input.batch_size,
        input.value,
        input.phase,
    )?;
    if cfg.profile {
        print_write_profile(input.engine, input.measurement);
    }
    let counters = collect_counter_delta(&baseline, &collect_counters(input.engine)?);

    Ok(make_measurement(
        cfg,
        input.workload,
        input.measurement,
        input.options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            batch_size: Some(input.batch_size),
            threads: Some(cfg.threads),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.num as u64),
            ops_per_sec: Some(rate(cfg.num as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    ))
}

fn run_concurrent_batch_write_phase(
    engine: &Arc<KvEngine>,
    num_keys: usize,
    writer_threads: usize,
    batch_size: usize,
    value: &[u8],
    phase: BatchWritePhase,
) -> Result<Duration> {
    let per_thread = num_keys / writer_threads;
    let remainder = num_keys % writer_threads;
    let start = Instant::now();

    let mut handles = vec![];
    for t in 0..writer_threads {
        let eng = engine.clone();
        let val = value.to_vec();
        handles.push(std::thread::spawn(move || {
            let thread_ops = per_thread + usize::from(t < remainder);
            let base_idx = t * per_thread + remainder.min(t);
            let mut next = 0usize;

            while next < thread_ops {
                let current_batch = (thread_ops - next).min(batch_size);
                let mut keys = Vec::with_capacity(current_batch);
                for i in 0..current_batch {
                    keys.push(
                        format!("key{:08}", phase.start_key + base_idx + next + i).into_bytes(),
                    );
                }
                match phase.op {
                    BatchWriteOp::Put => {
                        let batch: Vec<_> = keys
                            .iter()
                            .map(|key| WriteBatchRecord::Put(key.as_slice(), val.as_slice()))
                            .collect();
                        eng.write_batch(&batch).expect("write_batch failed");
                    }
                    BatchWriteOp::Delete => {
                        let batch: Vec<_> = keys
                            .iter()
                            .map(|key| WriteBatchRecord::Del(key.as_slice()))
                            .collect();
                        eng.write_batch(&batch).expect("write_batch delete failed");
                    }
                }
                next += current_batch;
            }
        }));
    }
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))?;
    }

    Ok(start.elapsed())
}

fn run_vlog_gc(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "vlog_gc";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, true);
    let engine = KvEngine::open(&path, options.clone())?;
    let entries_per_round = 5_000usize;
    let num_rounds = 3usize;
    let initial_value = vec![b'x'; 4096];
    let load_elapsed = populate_fixed_value(&engine, entries_per_round, &initial_value)?;
    let mut baseline = collect_counters(&engine)?;
    let mut measurements = Vec::new();

    for round in 1..=num_rounds {
        let padding = "x".repeat(4000);
        let value = format!("v{round}_{padding}");
        let write_start = Instant::now();
        for i in 0..entries_per_round {
            engine.put(format!("key{:08}", i).as_bytes(), value.as_bytes())?;
        }
        let write_elapsed = write_start.elapsed();
        engine.drain_flush()?;

        let gc_start = Instant::now();
        let _gc_count = engine.trigger_gc()?;
        let gc_elapsed = gc_start.elapsed();

        let after_round = collect_counters(&engine)?;
        measurements.push(make_measurement(
            cfg,
            workload,
            format!("round_{round}"),
            &options,
            MeasurementParams {
                num: Some(entries_per_round),
                value_size: Some(4096),
                seed: Some(cfg.seed),
                ..MeasurementParams::default()
            },
            MeasurementResult {
                load_elapsed_ms: Some(ms(load_elapsed)),
                measure_elapsed_ms: ms(write_elapsed + gc_elapsed),
                write_elapsed_ms: Some(ms(write_elapsed)),
                gc_elapsed_ms: Some(ms(gc_elapsed)),
                writes: Some(entries_per_round as u64),
                writes_per_sec: Some(rate(entries_per_round as u64, write_elapsed)),
                gc_rounds: Some(1),
                ..MeasurementResult::default()
            },
            collect_counter_delta(&baseline, &after_round),
        ));
        baseline = after_round;
    }

    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(measurements)
}

fn run_vlog_concurrent_gc(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "vlog_concurrent_gc";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, true);
    let engine = KvEngine::open(&path, options.clone())?;
    let initial_value = vec![b'x'; 4096];
    let load_elapsed = populate_fixed_value(&engine, 5_000, &initial_value)?;
    let baseline = collect_counters(&engine)?;

    let stop = Arc::new(AtomicBool::new(false));
    let wc = Arc::new(AtomicU64::new(0));
    let rc = Arc::new(AtomicU64::new(0));
    let gcc = Arc::new(AtomicU64::new(0));
    let seed = cfg.seed;
    let mut handles = vec![];

    {
        let eng = engine.clone();
        let stop = stop.clone();
        let wc = wc.clone();
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed);
            let val = vec![b'y'; 4096];
            let mut c = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("key{:08}", rng.gen_range(0..5_000));
                if eng.put(key.as_bytes(), &val).is_ok() {
                    c += 1;
                }
            }
            wc.fetch_add(c, Ordering::Relaxed);
        }));
    }

    {
        let eng = engine.clone();
        let stop = stop.clone();
        let rc = rc.clone();
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed.wrapping_add(100));
            let mut c = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("key{:08}", rng.gen_range(0..5_000));
                if eng.get(key.as_bytes()).is_ok() {
                    c += 1;
                }
            }
            rc.fetch_add(c, Ordering::Relaxed);
        }));
    }

    {
        let eng = engine.clone();
        let stop = stop.clone();
        let gcc = gcc.clone();
        handles.push(std::thread::spawn(move || {
            let mut c = 0u64;
            while !stop.load(Ordering::Relaxed) {
                if eng.trigger_gc().is_ok() {
                    c += 1;
                }
                std::thread::sleep(Duration::from_millis(500));
            }
            gcc.fetch_add(c, Ordering::Relaxed);
        }));
    }

    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(cfg.duration_secs));
    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("worker thread panicked"))?;
    }
    let elapsed = start.elapsed();

    let writes = wc.load(Ordering::Relaxed);
    let reads = rc.load(Ordering::Relaxed);
    let gc_rounds = gcc.load(Ordering::Relaxed);
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "mixed",
        &options,
        MeasurementParams {
            duration_secs: Some(cfg.duration_secs),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            writes: Some(writes),
            writes_per_sec: Some(rate(writes, elapsed)),
            reads: Some(reads),
            reads_per_sec: Some(rate(reads, elapsed)),
            gc_rounds: Some(gc_rounds),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_fillseq(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "fillseq";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let start = Instant::now();
    for i in 0..cfg.num {
        engine.put(format!("key{:08}", i).as_bytes(), &value)?;
    }
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    engine.drain_flush()?;
    let counters = collect_counters(&engine)?;
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "write",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.num as u64),
            ops_per_sec: Some(rate(cfg.num as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_fillrandom(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "fillrandom";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let mut rng = StdRng::seed_from_u64(cfg.seed);
    let mut key_buf = [0u8; 11];
    key_buf[..3].copy_from_slice(b"key");
    let start = Instant::now();
    for _ in 0..cfg.num {
        let n = rng.gen_range(0..cfg.num as u64);
        write!(&mut key_buf[3..], "{:08}", n).expect("key format");
        engine.put(&key_buf, &value)?;
    }
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    engine.drain_flush()?;
    let counters = collect_counters(&engine)?;
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "write",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.num as u64),
            ops_per_sec: Some(rate(cfg.num as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_readrandom(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "readrandom";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let mut rng = StdRng::seed_from_u64(cfg.seed + 123);
    let mut key = String::with_capacity(11);
    let start = Instant::now();
    let mut found = 0u64;
    for _ in 0..cfg.reads {
        key.clear();
        let _ = write!(&mut key, "key{:08}", rng.gen_range(0..cfg.num as u64));
        if engine.get(key.as_bytes())?.is_some() {
            found += 1;
        }
    }
    let elapsed = start.elapsed();
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "point_get",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            reads: Some(cfg.reads),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed + 123),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.reads as u64),
            ops_per_sec: Some(rate(cfg.reads as u64, elapsed)),
            found: Some(found),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_readwhilewriting(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "readwhilewriting";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let stop = Arc::new(AtomicBool::new(false));
    let wc = Arc::new(AtomicU64::new(0));
    let rc = Arc::new(AtomicU64::new(0));
    let seed = cfg.seed;
    let mut handles = vec![];

    {
        let eng = engine.clone();
        let stop = stop.clone();
        let wc = wc.clone();
        let value = vec![b'x'; cfg.value_size];
        let num = cfg.num;
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut c = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("key{:08}", rng.gen_range(0..num as u64));
                if eng.put(key.as_bytes(), &value).is_ok() {
                    c += 1;
                }
            }
            wc.fetch_add(c, Ordering::Relaxed);
        }));
    }

    for t in 0..cfg.readers {
        let eng = engine.clone();
        let stop = stop.clone();
        let rc = rc.clone();
        let num = cfg.num;
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed.wrapping_add(1000 + t as u64));
            let mut c = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("key{:08}", rng.gen_range(0..num as u64));
                if eng.get(key.as_bytes()).is_ok() {
                    c += 1;
                }
            }
            rc.fetch_add(c, Ordering::Relaxed);
        }));
    }

    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(cfg.duration_secs));
    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("worker thread panicked"))?;
    }
    let elapsed = start.elapsed();

    let writes = wc.load(Ordering::Relaxed);
    let reads = rc.load(Ordering::Relaxed);
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "mixed",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            duration_secs: Some(cfg.duration_secs),
            readers: Some(cfg.readers),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            writes: Some(writes),
            writes_per_sec: Some(rate(writes, elapsed)),
            reads: Some(reads),
            reads_per_sec: Some(rate(reads, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_readrandomwriterandom(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "readrandomwriterandom";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let stop = Arc::new(AtomicBool::new(false));
    let wc = Arc::new(AtomicU64::new(0));
    let rc = Arc::new(AtomicU64::new(0));
    let mut handles = vec![];

    for t in 0..cfg.threads {
        let eng = engine.clone();
        let stop = stop.clone();
        let wc = wc.clone();
        let rc = rc.clone();
        let value = vec![b'x'; cfg.value_size];
        let num = cfg.num;
        let seed = cfg.seed;
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed.wrapping_add(t as u64));
            let mut writes = 0u64;
            let mut reads = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let key = format!("key{:08}", rng.gen_range(0..num as u64));
                if rng.gen_bool(0.5) {
                    if eng.put(key.as_bytes(), &value).is_ok() {
                        writes += 1;
                    }
                } else if eng.get(key.as_bytes()).is_ok() {
                    reads += 1;
                }
            }
            wc.fetch_add(writes, Ordering::Relaxed);
            rc.fetch_add(reads, Ordering::Relaxed);
        }));
    }

    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(cfg.duration_secs));
    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("worker thread panicked"))?;
    }
    let elapsed = start.elapsed();

    let writes = wc.load(Ordering::Relaxed);
    let reads = rc.load(Ordering::Relaxed);
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "mixed",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            duration_secs: Some(cfg.duration_secs),
            threads: Some(cfg.threads),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            writes: Some(writes),
            writes_per_sec: Some(rate(writes, elapsed)),
            reads: Some(reads),
            reads_per_sec: Some(rate(reads, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_seekrandom(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "seekrandom";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_fixed_value(&engine, cfg.num, &vec![b'x'; cfg.value_size])?;
    let baseline = collect_counters(&engine)?;

    let mut rng = StdRng::seed_from_u64(cfg.seed + 999);
    let start = Instant::now();
    let mut total_nexts = 0u64;
    for _ in 0..cfg.seeks {
        let key = format!("key{:08}", rng.gen_range(0..cfg.num as u64));
        if let Ok(mut iter) = engine.scan(Bound::Included(key.as_bytes()), Bound::Unbounded) {
            for _ in 0..cfg.seek_nexts {
                if !iter.is_valid() {
                    break;
                }
                if iter.next().is_err() {
                    break;
                }
                total_nexts += 1;
            }
        }
    }
    let elapsed = start.elapsed();
    let counters = collect_counters(&engine)?;
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "seek",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            seeks: Some(cfg.seeks),
            seek_nexts: Some(cfg.seek_nexts),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed + 999),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.seeks as u64),
            ops_per_sec: Some(rate(cfg.seeks as u64, elapsed)),
            total_nexts: Some(total_nexts),
            ..MeasurementResult::default()
        },
        collect_counter_delta(&baseline, &counters),
    )])
}

fn run_overwrite(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "overwrite";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let mut rng = StdRng::seed_from_u64(cfg.seed);
    let mut key_buf = [0u8; 11];
    key_buf[..3].copy_from_slice(b"key");
    let value = vec![b'y'; cfg.value_size];
    let start = Instant::now();
    for _ in 0..cfg.num {
        let n = rng.gen_range(0..cfg.num as u64);
        write!(&mut key_buf[3..], "{:08}", n).expect("key format");
        engine.put(&key_buf, &value)?;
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
        "update",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.num as u64),
            ops_per_sec: Some(rate(cfg.num as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_readseq(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "readseq";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let start = Instant::now();
    let mut count = 0u64;
    let mut iter = engine.scan(Bound::Unbounded, Bound::Unbounded)?;
    while iter.is_valid() {
        count += 1;
        iter.next()?;
    }
    let elapsed = start.elapsed();
    anyhow::ensure!(
        count == cfg.num as u64,
        "readseq expected {} entries, got {}",
        cfg.num,
        count
    );
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "forward_scan",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            entries: Some(count),
            entries_per_sec: Some(rate(count, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_readseq_validate_order(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "readseq_validate_order";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let start = Instant::now();
    let mut count = 0u64;
    let mut prev_key = Vec::new();
    let mut has_prev = false;
    let mut iter = engine.scan(Bound::Unbounded, Bound::Unbounded)?;
    while iter.is_valid() {
        let current = iter.key();
        if has_prev {
            anyhow::ensure!(
                prev_key.as_slice() < current,
                "readseq_validate_order detected out-of-order scan: prev={:?} current={:?}",
                prev_key,
                current
            );
        }
        prev_key.clear();
        prev_key.extend_from_slice(current);
        has_prev = true;
        count += 1;
        iter.next()?;
    }
    let elapsed = start.elapsed();
    anyhow::ensure!(
        count == cfg.num as u64,
        "readseq_validate_order expected {} entries, got {}",
        cfg.num,
        count
    );
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "forward_placeholder",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            entries: Some(count),
            entries_per_sec: Some(rate(count, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_readmissing(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "readmissing";
    anyhow::ensure!(cfg.num >= 2, "readmissing requires --num >= 2");
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let load_start = Instant::now();
    for i in (0..cfg.num).step_by(2) {
        engine.put(format!("key{:08}", i).as_bytes(), &value)?;
    }
    engine.drain_flush()?;
    let load_elapsed = load_start.elapsed();
    let baseline = collect_counters(&engine)?;

    let mut rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
        cfg.seed,
        STEADY_STATE_KEY_STREAM_LABEL,
        0,
    ));
    let mut key_buf = [0u8; 11];
    key_buf[..3].copy_from_slice(b"key");
    let start = Instant::now();
    let mut found = 0u64;
    for _ in 0..cfg.reads {
        let n = rng.gen_range(0..cfg.num as u64 / 2) * 2 + 1;
        write!(&mut key_buf[3..], "{:08}", n).expect("key format");
        if engine.get(&key_buf)?.is_some() {
            found += 1;
        }
    }
    let elapsed = start.elapsed();
    anyhow::ensure!(
        found == 0,
        "readmissing expected 0 found entries, got {}",
        found
    );
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "negative_point_get",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            reads: Some(cfg.reads),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("ChaCha12Rng"),
            seed_derivation: Some(STEADY_STATE_SEED_VERSION),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.reads as u64),
            ops_per_sec: Some(rate(cfg.reads as u64, elapsed)),
            found: Some(found),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_point_read_missing_in_range(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "point_read_missing_in_range";
    if let Some(operation_mix) = &cfg.operation_mix {
        validate_read_only_operation_mix(operation_mix, cfg.operation_mix_period)?;
    }

    let selector = SteadyStateKeySelector::uniform_missing_in_range(cfg.num);
    let opened = open_loaded_steady_state_keyspace(cfg, workload)?;

    if cfg.warmup_secs > 0 {
        let warmup = run_steady_state_read_window(
            &opened.engine,
            cfg,
            selector.clone(),
            Duration::from_secs(cfg.warmup_secs),
            SteadyStateWindowPhase::Warmup,
            false,
        )?;
        anyhow::ensure!(
            warmup.read_hits == 0,
            "{workload} expected warmup reads to miss, got {} hits",
            warmup.read_hits
        );
    }

    let baseline = collect_counters(&opened.engine)?;
    let start = Instant::now();
    let window = run_steady_state_read_window(
        &opened.engine,
        cfg,
        selector,
        Duration::from_secs(cfg.measurement_secs),
        SteadyStateWindowPhase::Measurement,
        true,
    )?;
    let elapsed = start.elapsed();
    anyhow::ensure!(
        window.completed_operations >= 1,
        "{workload} completed no measured operations"
    );
    anyhow::ensure!(
        window.read_hits == 0,
        "point_read_missing_in_range expected 0 found entries, got {}",
        window.read_hits
    );
    let (flush_drain, counters, counter_snapshots) =
        finish_steady_state_measurement(cfg, &opened.path, &opened.engine, &baseline)?;

    let mut measurement = make_measurement(
        cfg,
        workload,
        "negative_point_get",
        &opened.options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("ChaCha12Rng"),
            seed_derivation: Some(STEADY_STATE_SEED_VERSION),
            key_selection: Some("uniform_absent_reserved_padding"),
            clients: Some(cfg.clients),
            warmup_secs: Some(cfg.warmup_secs),
            measurement_secs: Some(cfg.measurement_secs),
            operation_mix: Some("get=1.0".to_string()),
            operation_mix_period: Some(1),
            scan_limit: Some(cfg.scan_limit),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            settle_timeout_secs: cfg.settle_timeout_secs,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(opened.load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(window.completed_operations),
            ops_per_sec: Some(rate(window.completed_operations, elapsed)),
            reads: Some(window.reads),
            reads_per_sec: Some(rate(window.reads, elapsed)),
            found: Some(window.read_hits),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("measurement");
    measurement.record.task = Some(steady_state_task_record(
        cfg,
        "get=1.0",
        1,
        "closed_loop_read_only",
        "uniform_absent_reserved_padding",
        None,
    ));
    measurement.record.latency = cfg.latency_sample_every.map(|sample_every| {
        latency_record(
            sample_every,
            window.completed_operations,
            &window.latency_samples_ns,
        )
    });
    measurement.record.throughput = throughput_record(&window);
    measurement.record.golden_manifest = opened.golden_manifest;
    let mut validation =
        steady_state_validation_record(&window, "get=1.000000,put=0.000000".to_string());
    validation.expected_read_hits = Some(0);
    validation.expected_read_misses = Some(window.reads);
    measurement.record.validation = Some(validation);
    measurement.record.drain = Some(steady_state_drain_record(flush_drain));
    measurement.record.counter_snapshots = Some(counter_snapshots);

    Ok(vec![measurement])
}

fn run_point_read_uniform(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_steady_state_point_read_workload(
        cfg,
        "point_read_uniform",
        "uniform",
        None,
        SteadyStateKeySelector::uniform(cfg.num),
    )
}

fn run_point_read_zipfian(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_steady_state_point_read_workload(
        cfg,
        "point_read_zipfian",
        "scrambled_zipfian_0.99",
        Some(STEADY_STATE_ZIPFIAN_EXPONENT),
        SteadyStateKeySelector::scrambled_zipfian(cfg.num)?,
    )
}

struct OpenedSteadyStateKeyspace {
    path: PathBuf,
    options: LsmStorageOptions,
    engine: Arc<KvEngine>,
    load_elapsed: Duration,
    golden_manifest: Option<GoldenManifestRecord>,
}

fn prepare_steady_state_golden(cfg: &HarnessConfig) -> Result<BenchMeasurement> {
    let workload = "prepare_golden";
    let path = cfg
        .golden_path
        .as_ref()
        .context("--prepare-golden requires --golden-path")?;
    validate_golden_clone_paths(path, &cfg.base_path)?;
    remove_path(path)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }

    let options = cfg.build_options(false, false);
    let source_path = checkpoint_clone_source_path(path);
    remove_path(&source_path)?;
    let engine = KvEngine::open(&source_path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let load_start = Instant::now();
    for i in 0..cfg.num as u64 {
        engine.put(&steady_state_loaded_key(i), &value)?;
    }
    let load_elapsed = load_start.elapsed();
    let settle_start = Instant::now();
    engine.drain_flush()?;
    let settle_elapsed = settle_start.elapsed();
    let settle_timed_out = cfg
        .settle_timeout_secs
        .is_some_and(|timeout_secs| settle_elapsed > Duration::from_secs(timeout_secs));
    let level_layout = engine.dump_structure_string();
    let counters = collect_counters(&engine)?;
    let checkpoint_result = engine.create_checkpoint_with_options(
        path,
        CheckpointOptions {
            use_hard_links: true,
            include_vlog_indexes: true,
            ..CheckpointOptions::default()
        },
    );
    let close_result = engine.close();
    let cleanup_result = remove_path(&source_path);
    checkpoint_result.with_context(|| {
        format!(
            "failed to checkpoint prepared golden database from {} to {}",
            source_path.display(),
            path.display()
        )
    })?;
    close_result?;
    cleanup_result?;
    remove_file_if_exists(&checkpoint_target_lock_path(path))?;
    let manifest = build_golden_manifest_record(
        path,
        cfg,
        &options,
        level_layout,
        if settle_timed_out {
            "timed_out"
        } else {
            "settled"
        },
        settle_elapsed,
    )?;
    write_golden_manifest(path, manifest.clone())?;
    anyhow::ensure!(
        !settle_timed_out,
        "golden preparation timed out after {:.3} ms",
        ms(settle_elapsed)
    );

    let mut measurement = make_measurement(
        cfg,
        workload,
        "bulk_load",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("none"),
            seed_derivation: None,
            key_selection: Some("ordered"),
            settle_timeout_secs: cfg.settle_timeout_secs,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(load_elapsed + settle_elapsed),
            ops: Some(cfg.num as u64),
            ops_per_sec: Some(rate(cfg.num as u64, load_elapsed)),
            writes: Some(cfg.num as u64),
            writes_per_sec: Some(rate(cfg.num as u64, load_elapsed)),
            entries: Some(cfg.num as u64),
            entries_per_sec: Some(rate(cfg.num as u64, load_elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("prepare");
    measurement.record.golden_manifest = Some(manifest);
    measurement.record.drain = Some(DrainRecord {
        flush_drain_ms: ms(settle_elapsed),
        background_drain_ms: None,
        background_drain_status: "not_requested",
    });

    Ok(measurement)
}

fn open_loaded_steady_state_keyspace(
    cfg: &HarnessConfig,
    workload: &str,
) -> Result<OpenedSteadyStateKeyspace> {
    let path = cfg.path_for(workload);
    let options = cfg.build_options(false, false);
    if let Some(golden_path) = &cfg.golden_path {
        validate_golden_clone_paths(golden_path, &path)?;
        remove_path(&path)?;
        let start = Instant::now();
        let golden_manifest = read_and_validate_golden_manifest(cfg, golden_path, &options)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        copy_dir_recursively(golden_path, &path)?;
        let engine = KvEngine::open(&path, options.clone())?;
        return Ok(OpenedSteadyStateKeyspace {
            path,
            options,
            engine,
            load_elapsed: start.elapsed(),
            golden_manifest: Some(golden_manifest),
        });
    }

    let path = prepare_path(cfg, workload)?;
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let load_start = Instant::now();
    for i in 0..cfg.num as u64 {
        engine.put(&steady_state_loaded_key(i), &value)?;
    }
    engine.drain_flush()?;

    Ok(OpenedSteadyStateKeyspace {
        path,
        options,
        engine,
        load_elapsed: load_start.elapsed(),
        golden_manifest: None,
    })
}

fn finish_steady_state_measurement(
    cfg: &HarnessConfig,
    path: &Path,
    engine: &Arc<KvEngine>,
    baseline: &MeasurementCounters,
) -> Result<(Duration, MeasurementCounters, CounterSnapshotsRecord)> {
    let after = collect_counters(engine)?;
    let counters = collect_counter_delta(baseline, &after);
    let drain_start = Instant::now();
    engine.drain_flush()?;
    let flush_drain = drain_start.elapsed();
    engine.close()?;
    finalize_path(cfg, path)?;

    Ok((
        flush_drain,
        counters,
        CounterSnapshotsRecord {
            before: baseline.clone(),
            after,
        },
    ))
}

fn golden_manifest_path(path: &Path) -> PathBuf {
    path.join("steady-state-golden-manifest.json")
}

fn build_golden_manifest_record(
    path: &Path,
    cfg: &HarnessConfig,
    options: &LsmStorageOptions,
    level_layout: String,
    settle_status: &str,
    settle_elapsed: Duration,
) -> Result<GoldenManifestRecord> {
    let engine_options = engine_options_record(options);
    let mut manifest = GoldenManifestRecord {
        manifest_schema: GOLDEN_MANIFEST_SCHEMA_V1.to_string(),
        manifest_path: golden_manifest_path(path).display().to_string(),
        manifest_digest: String::new(),
        key_count: cfg.num,
        value_size: cfg.value_size,
        key_format: "be_u64_plus_ascii_zero_padding_20b".to_string(),
        engine_options_hash: engine_options_hash(&engine_options)?,
        engine_options,
        source_commit: source_commit(),
        sst_file_count: count_files_with_extension(path, "sst")?,
        vlog_file_count: count_files_with_extension(&path.join("vlog"), "vlog")?,
        level_layout,
        settle_status: settle_status.to_string(),
        settle_elapsed_ms: ms(settle_elapsed),
        settle_timeout_secs: cfg.settle_timeout_secs,
    };
    manifest.manifest_digest = golden_manifest_digest(&manifest)?;

    Ok(manifest)
}

fn write_golden_manifest(path: &Path, manifest: GoldenManifestRecord) -> Result<()> {
    let manifest_path = golden_manifest_path(path);

    let contents = serde_json::to_vec_pretty(&manifest)?;

    fs::write(&manifest_path, contents)
        .with_context(|| format!("failed to write {}", manifest_path.display()))
}

fn validate_golden_clone_paths(golden_path: &Path, target_path: &Path) -> Result<()> {
    let source = absolute_lexical_path(golden_path)?;
    let target = absolute_lexical_path(target_path)?;
    anyhow::ensure!(
        source != target,
        "workload path {} must differ from --golden-path {}",
        target_path.display(),
        golden_path.display()
    );
    anyhow::ensure!(
        !target.starts_with(&source),
        "workload path {} must not be inside --golden-path {}",
        target_path.display(),
        golden_path.display()
    );
    anyhow::ensure!(
        !source.starts_with(&target),
        "--golden-path {} must not be inside workload path {}",
        golden_path.display(),
        target_path.display()
    );

    Ok(())
}

fn absolute_lexical_path(path: &Path) -> Result<PathBuf> {
    let raw_path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("failed to read current directory")?
            .join(path)
    };

    let components: Vec<_> = raw_path.components().collect();
    let mut candidate = PathBuf::new();
    let mut existing_prefix = PathBuf::new();
    let mut remaining_start = 0usize;
    for (idx, component) in components.iter().copied().enumerate() {
        push_lexical_component(&mut candidate, component);
        if candidate.exists() {
            existing_prefix = fs::canonicalize(&candidate)
                .with_context(|| format!("failed to canonicalize {}", candidate.display()))?;
            remaining_start = idx + 1;
        }
    }

    let mut normalized = existing_prefix;
    for component in components.into_iter().skip(remaining_start) {
        push_lexical_component(&mut normalized, component);
    }

    Ok(normalized)
}

fn push_lexical_component(path: &mut PathBuf, component: Component<'_>) {
    match component {
        Component::Prefix(prefix) => path.push(prefix.as_os_str()),
        Component::RootDir => path.push(component.as_os_str()),
        Component::CurDir => {}
        Component::ParentDir => {
            path.pop();
        }
        Component::Normal(part) => path.push(part),
    }
}

fn read_and_validate_golden_manifest(
    cfg: &HarnessConfig,
    golden_path: &Path,
    options: &LsmStorageOptions,
) -> Result<GoldenManifestRecord> {
    let manifest_path = golden_manifest_path(golden_path);
    let contents = fs::read(&manifest_path)
        .with_context(|| format!("failed to read {}", manifest_path.display()))?;
    let manifest: GoldenManifestRecord = serde_json::from_slice(&contents)
        .with_context(|| format!("failed to parse {}", manifest_path.display()))?;
    anyhow::ensure!(
        golden_manifest_digest_matches(&manifest)?,
        "golden manifest digest does not match manifest contents"
    );
    anyhow::ensure!(
        manifest.manifest_schema == GOLDEN_MANIFEST_SCHEMA_V1,
        "unsupported golden manifest schema {}",
        manifest.manifest_schema
    );
    let expected_options = engine_options_record(options);
    anyhow::ensure!(
        manifest.key_count == cfg.num,
        "golden key_count {} does not match requested {}",
        manifest.key_count,
        cfg.num
    );
    anyhow::ensure!(
        manifest.value_size == cfg.value_size,
        "golden value_size {} does not match requested {}",
        manifest.value_size,
        cfg.value_size
    );
    anyhow::ensure!(
        manifest.key_format == "be_u64_plus_ascii_zero_padding_20b",
        "unsupported golden key_format {}",
        manifest.key_format
    );
    let current_source_commit = source_commit();
    anyhow::ensure!(
        manifest.source_commit != "unknown" && current_source_commit != "unknown",
        "golden source_commit must be known for --clone-golden validation"
    );
    anyhow::ensure!(
        manifest.source_commit == current_source_commit,
        "golden source_commit {} does not match current source_commit {}",
        manifest.source_commit,
        current_source_commit
    );
    anyhow::ensure!(
        manifest.engine_options == expected_options,
        "golden engine options do not match requested options"
    );
    anyhow::ensure!(
        golden_manifest_engine_options_hash_matches(&manifest, &expected_options)?,
        "golden engine options hash does not match requested options"
    );
    anyhow::ensure!(
        manifest.settle_status == "settled",
        "golden database is not settled: {}",
        manifest.settle_status
    );

    Ok(manifest)
}

fn engine_options_record(options: &LsmStorageOptions) -> EngineOptionsRecord {
    EngineOptionsRecord {
        wal: options.enable_wal,
        serializable: options.serializable,
        value_separation: options
            .value_separation
            .as_ref()
            .is_some_and(|vlog| vlog.enabled),
        compaction: compaction_name(&options.compaction_options).to_string(),
        target_sst_size: options.target_sst_size,
        memtable_limit: options.num_memtable_limit,
        cache_capacity: options.block_cache_capacity,
    }
}

fn engine_options_hash(options: &EngineOptionsRecord) -> Result<String> {
    Ok(stable_digest(&serde_json::to_vec(options)?))
}

fn legacy_engine_options_hash(options: &EngineOptionsRecord) -> Result<String> {
    let legacy = LegacyEngineOptionsRecord::from(options);

    Ok(stable_digest(&serde_json::to_vec(&legacy)?))
}

fn golden_manifest_engine_options_hash_matches(
    manifest: &GoldenManifestRecord,
    expected_options: &EngineOptionsRecord,
) -> Result<bool> {
    if manifest.engine_options_hash == engine_options_hash(expected_options)? {
        return Ok(true);
    }

    Ok(!expected_options.serializable
        && !manifest.engine_options.serializable
        && manifest.engine_options_hash == legacy_engine_options_hash(expected_options)?)
}

fn golden_baseline_record(path: &Path, engine: &KvEngine) -> Result<GoldenBaselineRecord> {
    Ok(GoldenBaselineRecord {
        sst_file_count: count_files_with_extension(path, "sst")?,
        vlog_file_count: count_files_with_extension(&path.join("vlog"), "vlog")?,
        level_layout: engine.dump_structure_string(),
        counters: collect_counters(engine)?,
    })
}

fn count_files_with_extension(path: &Path, extension: &str) -> Result<usize> {
    let mut count = 0usize;

    match fs::read_dir(path) {
        Ok(entries) => {
            for entry in entries {
                let entry =
                    entry.with_context(|| format!("failed to read entry in {}", path.display()))?;
                let entry_path = entry.path();
                if entry_path.is_dir() {
                    count += count_files_with_extension(&entry_path, extension)?;
                } else if entry_path.extension().is_some_and(|ext| ext == extension) {
                    count += 1;
                }
            }
            Ok(count)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(err).with_context(|| format!("failed to read {}", path.display())),
    }
}

fn copy_dir_recursively(source: &Path, target: &Path) -> Result<()> {
    fs::create_dir_all(target).with_context(|| format!("failed to create {}", target.display()))?;
    for entry in
        fs::read_dir(source).with_context(|| format!("failed to read {}", source.display()))?
    {
        let entry =
            entry.with_context(|| format!("failed to read entry in {}", source.display()))?;
        let source_path = entry.path();
        let target_path = target.join(entry.file_name());
        if source_path.is_dir() {
            copy_dir_recursively(&source_path, &target_path)?;
        } else {
            fs::copy(&source_path, &target_path).with_context(|| {
                format!(
                    "failed to copy {} to {}",
                    source_path.display(),
                    target_path.display()
                )
            })?;
        }
    }

    Ok(())
}

fn stable_digest(bytes: &[u8]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }

    format!("fnv1a64:{hash:016x}")
}

fn golden_manifest_digest(manifest: &GoldenManifestRecord) -> Result<String> {
    let digest_record = GoldenManifestDigestRecord {
        manifest_schema: &manifest.manifest_schema,
        key_count: manifest.key_count,
        value_size: manifest.value_size,
        key_format: &manifest.key_format,
        engine_options: &manifest.engine_options,
        engine_options_hash: &manifest.engine_options_hash,
        source_commit: &manifest.source_commit,
        sst_file_count: manifest.sst_file_count,
        vlog_file_count: manifest.vlog_file_count,
        level_layout: &manifest.level_layout,
        settle_status: &manifest.settle_status,
        settle_timeout_secs: manifest.settle_timeout_secs,
    };

    Ok(stable_digest(&serde_json::to_vec(&digest_record)?))
}

fn legacy_golden_manifest_digest(manifest: &GoldenManifestRecord) -> Result<String> {
    let legacy_options = LegacyEngineOptionsRecord::from(&manifest.engine_options);
    let digest_record = LegacyGoldenManifestDigestRecord {
        manifest_schema: &manifest.manifest_schema,
        key_count: manifest.key_count,
        value_size: manifest.value_size,
        key_format: &manifest.key_format,
        engine_options: &legacy_options,
        engine_options_hash: &manifest.engine_options_hash,
        source_commit: &manifest.source_commit,
        sst_file_count: manifest.sst_file_count,
        vlog_file_count: manifest.vlog_file_count,
        level_layout: &manifest.level_layout,
        settle_status: &manifest.settle_status,
        settle_timeout_secs: manifest.settle_timeout_secs,
    };

    Ok(stable_digest(&serde_json::to_vec(&digest_record)?))
}

fn golden_manifest_digest_matches(manifest: &GoldenManifestRecord) -> Result<bool> {
    if manifest.manifest_digest == golden_manifest_digest(manifest)? {
        return Ok(true);
    }
    let legacy_options_hash = legacy_engine_options_hash(&manifest.engine_options)?;

    Ok(!manifest.engine_options.serializable
        && manifest.engine_options_hash == legacy_options_hash
        && manifest.manifest_digest == legacy_golden_manifest_digest(manifest)?)
}

fn source_commit() -> String {
    if let Some(commit) = option_env!("GITHUB_SHA").filter(|commit| !commit.trim().is_empty()) {
        return commit.to_string();
    }

    runtime_git_source_commit().unwrap_or_else(|| "unknown".to_string())
}

fn runtime_git_source_commit() -> Option<String> {
    let repo_dir = option_env!("CARGO_MANIFEST_DIR").unwrap_or(".");
    let output = Command::new("git")
        .args(["-C", repo_dir, "rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let commit = String::from_utf8(output.stdout).ok()?;

    let commit = commit.trim();

    (!commit.is_empty()).then(|| commit.to_string())
}

fn run_idle(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "idle";
    if cfg.operation_mix.is_some() {
        bail!("idle does not support --operation-mix");
    }

    let opened = open_loaded_steady_state_keyspace(cfg, workload)?;
    let baseline = collect_counters(&opened.engine)?;
    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(cfg.measurement_secs));
    let elapsed = start.elapsed();
    let (flush_drain, counters, counter_snapshots) =
        finish_steady_state_measurement(cfg, &opened.path, &opened.engine, &baseline)?;

    let mut measurement = make_measurement(
        cfg,
        workload,
        "idle_wait",
        &opened.options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("none"),
            seed_derivation: None,
            key_selection: Some("none"),
            clients: Some(0),
            warmup_secs: Some(0),
            measurement_secs: Some(cfg.measurement_secs),
            operation_mix: Some("idle=1.0".to_string()),
            operation_mix_period: Some(1),
            scan_limit: Some(cfg.scan_limit),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            settle_timeout_secs: cfg.settle_timeout_secs,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(opened.load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(0),
            ops_per_sec: Some(0.0),
            reads: Some(0),
            reads_per_sec: Some(0.0),
            writes: Some(0),
            writes_per_sec: Some(0.0),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("measurement");
    measurement.record.task = Some(SteadyStateTaskRecord {
        clients: 0,
        warmup_secs: 0,
        measurement_secs: cfg.measurement_secs,
        operation_mix: "idle=1.0".to_string(),
        operation_mix_period: 1,
        operation_mix_scheduler: "idle_wait",
        key_selection: "none",
        scan_limit: cfg.scan_limit,
        seed: cfg.seed,
        rng_algorithm: "none",
        rng_crate_version: RAND_CHACHA_VERSION,
        seed_derivation: "none",
        scramble_function: "none",
        zipfian_exponent: None,
        key_format: "be_u64_plus_ascii_zero_padding_20b",
        transaction_hot_set: None,
        transaction_reads: None,
        transaction_updates: None,
        transaction_retries: None,
        transaction_conflict_latency: None,
    });
    let mut validation = steady_state_validation_record(
        &SteadyStateWindowStats::default(),
        "idle=1.000000".to_string(),
    );
    validation.expected_read_hits = None;
    validation.expected_read_misses = None;
    validation.min_completed_operations = 0;
    measurement.record.validation = Some(validation);
    measurement.record.drain = Some(steady_state_drain_record(flush_drain));
    measurement.record.golden_manifest = opened.golden_manifest;
    measurement.record.counter_snapshots = Some(counter_snapshots);

    Ok(vec![measurement])
}

fn run_steady_state_point_read_workload(
    cfg: &HarnessConfig,
    workload: &'static str,
    key_selection: &'static str,
    zipfian_exponent: Option<f64>,
    selector: SteadyStateKeySelector,
) -> Result<Vec<BenchMeasurement>> {
    if let Some(operation_mix) = &cfg.operation_mix {
        validate_read_only_operation_mix(operation_mix, cfg.operation_mix_period)?;
    }

    let opened = open_loaded_steady_state_keyspace(cfg, workload)?;

    if cfg.warmup_secs > 0 {
        let _warmup = run_steady_state_read_window(
            &opened.engine,
            cfg,
            selector.clone(),
            Duration::from_secs(cfg.warmup_secs),
            SteadyStateWindowPhase::Warmup,
            false,
        )?;
    }

    let baseline = collect_counters(&opened.engine)?;
    let start = Instant::now();
    let window = run_steady_state_read_window(
        &opened.engine,
        cfg,
        selector,
        Duration::from_secs(cfg.measurement_secs),
        SteadyStateWindowPhase::Measurement,
        true,
    )?;
    let elapsed = start.elapsed();
    let (flush_drain, counters, counter_snapshots) =
        finish_steady_state_measurement(cfg, &opened.path, &opened.engine, &baseline)?;

    anyhow::ensure!(
        window.completed_operations >= 1,
        "{workload} completed no measured operations"
    );
    anyhow::ensure!(
        window.read_misses == 0,
        "{workload} expected all reads to hit, got {} misses",
        window.read_misses
    );

    let mut measurement = make_measurement(
        cfg,
        workload,
        "point_get",
        &opened.options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("ChaCha12Rng"),
            seed_derivation: Some(STEADY_STATE_SEED_VERSION),
            key_selection: Some(key_selection),
            clients: Some(cfg.clients),
            warmup_secs: Some(cfg.warmup_secs),
            measurement_secs: Some(cfg.measurement_secs),
            operation_mix: Some("get=1.0".to_string()),
            operation_mix_period: Some(1),
            scan_limit: Some(cfg.scan_limit),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            settle_timeout_secs: cfg.settle_timeout_secs,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(opened.load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(window.completed_operations),
            ops_per_sec: Some(rate(window.completed_operations, elapsed)),
            reads: Some(window.reads),
            reads_per_sec: Some(rate(window.reads, elapsed)),
            found: Some(window.read_hits),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("measurement");
    measurement.record.task = Some(steady_state_task_record(
        cfg,
        "get=1.0",
        1,
        "closed_loop_read_only",
        key_selection,
        zipfian_exponent,
    ));
    measurement.record.latency = cfg.latency_sample_every.map(|sample_every| {
        latency_record(
            sample_every,
            window.completed_operations,
            &window.latency_samples_ns,
        )
    });
    measurement.record.throughput = throughput_record(&window);
    measurement.record.validation = Some(steady_state_validation_record(
        &window,
        "get=1.000000,put=0.000000".to_string(),
    ));
    measurement.record.drain = Some(steady_state_drain_record(flush_drain));
    measurement.record.golden_manifest = opened.golden_manifest;
    measurement.record.counter_snapshots = Some(counter_snapshots);

    Ok(vec![measurement])
}

fn run_range_scan_uniform(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "range_scan_uniform";
    if let Some(operation_mix) = &cfg.operation_mix {
        validate_scan_only_operation_mix(operation_mix, cfg.operation_mix_period)?;
    }

    let opened = open_loaded_steady_state_keyspace(cfg, workload)?;

    if cfg.warmup_secs > 0 {
        let warmup = run_steady_state_scan_window(
            &opened.engine,
            cfg,
            Duration::from_secs(cfg.warmup_secs),
            SteadyStateWindowPhase::Warmup,
            false,
        )?;
        validate_range_scan_window(workload, &warmup)?;
    }

    let baseline = collect_counters(&opened.engine)?;
    let start = Instant::now();
    let window = run_steady_state_scan_window(
        &opened.engine,
        cfg,
        Duration::from_secs(cfg.measurement_secs),
        SteadyStateWindowPhase::Measurement,
        true,
    )?;
    let elapsed = start.elapsed();
    let (flush_drain, counters, counter_snapshots) =
        finish_steady_state_measurement(cfg, &opened.path, &opened.engine, &baseline)?;

    anyhow::ensure!(
        window.completed_operations >= 1,
        "range_scan_uniform completed no measured operations"
    );
    validate_range_scan_window(workload, &window)?;

    let mut measurement = make_measurement(
        cfg,
        workload,
        "range_scan",
        &opened.options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("ChaCha12Rng"),
            seed_derivation: Some(STEADY_STATE_SEED_VERSION),
            key_selection: Some("uniform"),
            clients: Some(cfg.clients),
            warmup_secs: Some(cfg.warmup_secs),
            measurement_secs: Some(cfg.measurement_secs),
            operation_mix: Some("scan=1.0".to_string()),
            operation_mix_period: Some(1),
            scan_limit: Some(cfg.scan_limit),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            settle_timeout_secs: cfg.settle_timeout_secs,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(opened.load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(window.completed_operations),
            ops_per_sec: Some(rate(window.completed_operations, elapsed)),
            entries: Some(window.scan_rows),
            entries_per_sec: Some(rate(window.scan_rows, elapsed)),
            reads: Some(window.scans),
            reads_per_sec: Some(rate(window.scans, elapsed)),
            total_nexts: Some(window.scan_rows),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("measurement");
    measurement.record.task = Some(steady_state_task_record(
        cfg,
        "scan=1.0",
        1,
        "closed_loop_scan",
        "uniform",
        None,
    ));
    measurement.record.latency = cfg.latency_sample_every.map(|sample_every| {
        latency_record(
            sample_every,
            window.completed_operations,
            &window.latency_samples_ns,
        )
    });
    measurement.record.throughput = throughput_record(&window);
    let mut validation = steady_state_validation_record(&window, "scan=1.000000".to_string());
    validation.expected_read_hits = None;
    validation.expected_read_misses = None;
    measurement.record.validation = Some(validation);
    measurement.record.drain = Some(steady_state_drain_record(flush_drain));
    measurement.record.golden_manifest = opened.golden_manifest;
    measurement.record.counter_snapshots = Some(counter_snapshots);

    Ok(vec![measurement])
}

fn run_read_heavy_zipfian(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_mixed_zipfian_workload(cfg, "read_heavy_zipfian", "get=0.95,put=0.05")
}

fn run_balanced_zipfian(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_mixed_zipfian_workload(cfg, "balanced_zipfian", "get=0.5,put=0.5")
}

fn run_update_heavy_zipfian(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    run_mixed_zipfian_workload(cfg, "update_heavy_zipfian", "get=0.05,put=0.95")
}

fn resolved_write_only_operation_mix(cfg: &HarnessConfig) -> Result<(String, usize)> {
    match &cfg.operation_mix {
        Some(operation_mix) => {
            validate_write_only_operation_mix(operation_mix, cfg.operation_mix_period)?;

            Ok((operation_mix.clone(), cfg.operation_mix_period))
        }
        None => Ok(("put=1.0".to_string(), 1)),
    }
}

fn run_mixed_zipfian_workload(
    cfg: &HarnessConfig,
    workload: &'static str,
    default_operation_mix: &'static str,
) -> Result<Vec<BenchMeasurement>> {
    let operation_mix = cfg
        .operation_mix
        .clone()
        .unwrap_or_else(|| default_operation_mix.to_string());
    let mix = SteadyStateOperationMix::parse(&operation_mix, cfg.operation_mix_period)?;
    let opened = open_loaded_steady_state_keyspace(cfg, workload)?;

    let sampler = Arc::new(ZipfianSampler::new(cfg.num, STEADY_STATE_ZIPFIAN_EXPONENT)?);
    let mut post_warmup_baseline = None;
    if cfg.warmup_secs > 0 {
        let _warmup = run_steady_state_mixed_window(
            &opened.engine,
            cfg,
            &mix,
            sampler.clone(),
            Duration::from_secs(cfg.warmup_secs),
            SteadyStateWindowPhase::Warmup,
            false,
        )?;
        opened.engine.drain_flush()?;
        post_warmup_baseline = Some(golden_baseline_record(&opened.path, &opened.engine)?);
    }

    let baseline = collect_counters(&opened.engine)?;
    let start = Instant::now();
    let window = run_steady_state_mixed_window(
        &opened.engine,
        cfg,
        &mix,
        sampler,
        Duration::from_secs(cfg.measurement_secs),
        SteadyStateWindowPhase::Measurement,
        true,
    )?;
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&opened.engine, workload);
    }
    let (flush_drain, counters, counter_snapshots) =
        finish_steady_state_measurement(cfg, &opened.path, &opened.engine, &baseline)?;

    anyhow::ensure!(
        window.completed_operations >= 1,
        "{workload} completed no measured operations"
    );
    anyhow::ensure!(
        window.read_misses == 0,
        "{workload} expected all reads to hit, got {} misses",
        window.read_misses
    );
    mix.validate_complete_periods(window.complete_period_gets, window.complete_period_puts)?;

    let mut measurement = make_measurement(
        cfg,
        workload,
        "mixed_closed_loop",
        &opened.options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("ChaCha12Rng"),
            seed_derivation: Some(STEADY_STATE_SEED_VERSION),
            key_selection: Some("scrambled_zipfian_0.99"),
            clients: Some(cfg.clients),
            warmup_secs: Some(cfg.warmup_secs),
            measurement_secs: Some(cfg.measurement_secs),
            operation_mix: Some(operation_mix.clone()),
            operation_mix_period: Some(cfg.operation_mix_period),
            scan_limit: Some(cfg.scan_limit),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            settle_timeout_secs: cfg.settle_timeout_secs,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(opened.load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(window.completed_operations),
            ops_per_sec: Some(rate(window.completed_operations, elapsed)),
            reads: Some(window.reads),
            reads_per_sec: Some(rate(window.reads, elapsed)),
            writes: Some(window.writes),
            writes_per_sec: Some(rate(window.writes, elapsed)),
            found: Some(window.read_hits),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("measurement");
    measurement.record.task = Some(steady_state_task_record(
        cfg,
        operation_mix.clone(),
        cfg.operation_mix_period,
        "per_client_shuffled_period_cycle",
        "scrambled_zipfian_0.99",
        Some(STEADY_STATE_ZIPFIAN_EXPONENT),
    ));
    measurement.record.latency = cfg.latency_sample_every.map(|sample_every| {
        latency_record(
            sample_every,
            window.completed_operations,
            &window.latency_samples_ns,
        )
    });
    measurement.record.throughput = throughput_record(&window);
    measurement.record.validation = Some(steady_state_validation_record(
        &window,
        format!(
            "get={:.6},put={:.6}",
            window.reads as f64 / window.completed_operations as f64,
            window.writes as f64 / window.completed_operations as f64
        ),
    ));
    measurement.record.drain = Some(steady_state_drain_record(flush_drain));
    measurement.record.golden_manifest = opened.golden_manifest;
    measurement.record.post_warmup_baseline = post_warmup_baseline;
    measurement.record.counter_snapshots = Some(counter_snapshots);

    Ok(vec![measurement])
}

fn run_sustained_ingest(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "sustained_ingest";
    let (operation_mix, operation_mix_period) = resolved_write_only_operation_mix(cfg)?;

    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let next_key_id = Arc::new(AtomicU64::new(0));

    if cfg.warmup_secs > 0 {
        let _warmup = run_steady_state_ingest_window(
            &engine,
            cfg,
            &next_key_id,
            operation_mix_period,
            Duration::from_secs(cfg.warmup_secs),
            SteadyStateWindowPhase::Warmup,
            false,
        )?;
        engine.drain_flush()?;
    }

    let baseline = collect_counters(&engine)?;
    let start = Instant::now();
    let window = run_steady_state_ingest_window(
        &engine,
        cfg,
        &next_key_id,
        operation_mix_period,
        Duration::from_secs(cfg.measurement_secs),
        SteadyStateWindowPhase::Measurement,
        true,
    )?;
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    let (flush_drain, counters, counter_snapshots) =
        finish_steady_state_measurement(cfg, &path, &engine, &baseline)?;

    anyhow::ensure!(
        window.completed_operations >= 1,
        "sustained_ingest completed no measured operations"
    );

    let mut measurement = make_measurement(
        cfg,
        workload,
        "write_closed_loop",
        &options,
        MeasurementParams {
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("ChaCha12Rng"),
            seed_derivation: Some(STEADY_STATE_SEED_VERSION),
            key_selection: Some("unique_sequential"),
            clients: Some(cfg.clients),
            warmup_secs: Some(cfg.warmup_secs),
            measurement_secs: Some(cfg.measurement_secs),
            operation_mix: Some(operation_mix.clone()),
            operation_mix_period: Some(operation_mix_period),
            scan_limit: Some(cfg.scan_limit),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            settle_timeout_secs: cfg.settle_timeout_secs,
            ..MeasurementParams::default()
        },
        MeasurementResult {
            measure_elapsed_ms: ms(elapsed),
            ops: Some(window.completed_operations),
            ops_per_sec: Some(rate(window.completed_operations, elapsed)),
            entries: Some(window.writes),
            entries_per_sec: Some(rate(window.writes, elapsed)),
            writes: Some(window.writes),
            writes_per_sec: Some(rate(window.writes, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("measurement");
    measurement.record.task = Some(steady_state_task_record(
        cfg,
        operation_mix.clone(),
        operation_mix_period,
        "closed_loop_unique_sequential",
        "unique_sequential",
        None,
    ));
    measurement.record.latency = cfg.latency_sample_every.map(|sample_every| {
        latency_record(
            sample_every,
            window.completed_operations,
            &window.latency_samples_ns,
        )
    });
    measurement.record.throughput = throughput_record(&window);
    let mut validation = steady_state_validation_record(
        &window,
        format!(
            "put={:.6}",
            window.writes as f64 / window.completed_operations as f64
        ),
    );
    validation.expected_read_hits = None;
    validation.expected_read_misses = None;
    measurement.record.validation = Some(validation);
    measurement.record.drain = Some(steady_state_drain_record(flush_drain));
    measurement.record.counter_snapshots = Some(counter_snapshots);

    Ok(vec![measurement])
}

fn run_transaction_contention(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "transaction_contention";
    if cfg.operation_mix.is_some() {
        bail!("transaction_contention does not support --operation-mix");
    }

    let path = prepare_path(cfg, workload)?;
    let mut options = cfg.build_options(false, false);
    options.serializable = true;
    let engine = KvEngine::open(&path, options.clone())?;
    let value = vec![b'x'; cfg.value_size];
    let load_start = Instant::now();
    for i in 0..cfg.num as u64 {
        engine.put(&steady_state_loaded_key(i), &value)?;
    }
    engine.drain_flush()?;
    let load_elapsed = load_start.elapsed();

    if cfg.warmup_secs > 0 {
        let warmup = run_steady_state_transaction_window(
            &engine,
            cfg,
            Duration::from_secs(cfg.warmup_secs),
            SteadyStateWindowPhase::Warmup,
            false,
        )?;
        anyhow::ensure!(
            warmup.transaction_attempts
                == warmup.transaction_commits + warmup.transaction_conflicts,
            "transaction_contention warmup attempts {} did not equal commits {} plus conflicts {}",
            warmup.transaction_attempts,
            warmup.transaction_commits,
            warmup.transaction_conflicts
        );
        anyhow::ensure!(
            warmup.read_misses == 0,
            "transaction_contention warmup expected all reads to hit, got {} misses",
            warmup.read_misses
        );
        engine.drain_flush()?;
    }

    let baseline = collect_counters(&engine)?;
    let start = Instant::now();
    let window = run_steady_state_transaction_window(
        &engine,
        cfg,
        Duration::from_secs(cfg.measurement_secs),
        SteadyStateWindowPhase::Measurement,
        true,
    )?;
    let elapsed = start.elapsed();
    if cfg.profile {
        print_write_profile(&engine, workload);
    }
    let (flush_drain, counters, counter_snapshots) =
        finish_steady_state_measurement(cfg, &path, &engine, &baseline)?;

    anyhow::ensure!(
        window.completed_operations >= 1,
        "transaction_contention completed no measured operations"
    );
    anyhow::ensure!(
        window.transaction_attempts == window.transaction_commits + window.transaction_conflicts,
        "transaction_contention attempts {} did not equal commits {} plus conflicts {}",
        window.transaction_attempts,
        window.transaction_commits,
        window.transaction_conflicts
    );
    anyhow::ensure!(
        window.read_misses == 0,
        "transaction_contention expected all reads to hit, got {} misses",
        window.read_misses
    );

    let operation_mix = format!(
        "txn_reads={},txn_updates={},txn_retries={}",
        cfg.transaction_reads, cfg.transaction_updates, cfg.transaction_retries
    );
    let mut measurement = make_measurement(
        cfg,
        workload,
        "serializable_hot_set",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            rng_algorithm: Some("ChaCha12Rng"),
            seed_derivation: Some(STEADY_STATE_SEED_VERSION),
            key_selection: Some("uniform_hot_set"),
            clients: Some(cfg.clients),
            warmup_secs: Some(cfg.warmup_secs),
            measurement_secs: Some(cfg.measurement_secs),
            operation_mix: Some(operation_mix.clone()),
            operation_mix_period: Some(1),
            scan_limit: Some(cfg.scan_limit),
            latency_sample_every: cfg.latency_sample_every,
            offered_rate_ops_per_sec: cfg.offered_rate_ops_per_sec,
            settle_timeout_secs: cfg.settle_timeout_secs,
            transaction_hot_set: Some(cfg.transaction_hot_set),
            transaction_reads: Some(cfg.transaction_reads),
            transaction_updates: Some(cfg.transaction_updates),
            transaction_retries: Some(cfg.transaction_retries),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(window.completed_operations),
            ops_per_sec: Some(rate(window.completed_operations, elapsed)),
            reads: Some(window.reads),
            reads_per_sec: Some(rate(window.reads, elapsed)),
            writes: Some(window.writes),
            writes_per_sec: Some(rate(window.writes, elapsed)),
            found: Some(window.read_hits),
            ..MeasurementResult::default()
        },
        counters,
    );
    measurement.record.phase = Some("measurement");
    let mut task = steady_state_task_record(
        cfg,
        operation_mix.clone(),
        1,
        "closed_loop_serializable_transaction",
        "uniform_hot_set",
        None,
    );
    task.transaction_hot_set = Some(cfg.transaction_hot_set);
    task.transaction_reads = Some(cfg.transaction_reads);
    task.transaction_updates = Some(cfg.transaction_updates);
    task.transaction_retries = Some(cfg.transaction_retries);
    task.transaction_conflict_latency = Some(true);
    measurement.record.task = Some(task);
    measurement.record.latency = cfg.latency_sample_every.map(|sample_every| {
        latency_record(
            sample_every,
            window.transaction_attempts,
            &window.latency_samples_ns,
        )
    });
    measurement.record.throughput = throughput_record(&window);
    let mut validation = steady_state_validation_record(&window, operation_mix);
    validation.expected_read_hits = Some(window.reads);
    validation.expected_read_misses = Some(0);
    measurement.record.validation = Some(validation);
    measurement.record.drain = Some(steady_state_drain_record(flush_drain));
    measurement.record.counter_snapshots = Some(counter_snapshots);

    Ok(vec![measurement])
}

fn run_seekrandomwhilewriting(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "seekrandomwhilewriting";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_fixed_value(&engine, cfg.num, &vec![b'x'; cfg.value_size])?;
    let baseline = collect_counters(&engine)?;

    let stop = Arc::new(AtomicBool::new(false));
    let wc = Arc::new(AtomicU64::new(0));
    let write_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let mut handles = vec![];

    {
        let eng = engine.clone();
        let stop = stop.clone();
        let wc = wc.clone();
        let write_err = write_err.clone();
        let num = cfg.num;
        let value_size = cfg.value_size;
        let seed = cfg.seed;
        handles.push(std::thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut key_buf = [0u8; 11];
            key_buf[..3].copy_from_slice(b"key");
            let value = vec![b'x'; value_size];
            let mut c = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let n = rng.gen_range(0..num as u64);
                write!(&mut key_buf[3..], "{:08}", n).expect("key format");
                match eng.put(&key_buf, &value) {
                    Ok(()) => c += 1,
                    Err(e) => {
                        *write_err.lock() = Some(format!("{e}"));
                        break;
                    }
                }
            }
            wc.fetch_add(c, Ordering::Relaxed);
        }));
    }

    let mut rng = StdRng::seed_from_u64(cfg.seed + 999);
    let mut key_buf = [0u8; 11];
    key_buf[..3].copy_from_slice(b"key");
    let start = Instant::now();
    let seek_result: Result<u64> = (|| {
        let mut total_nexts = 0u64;
        for _ in 0..cfg.seeks {
            let n = rng.gen_range(0..cfg.num as u64);
            write!(&mut key_buf[3..], "{:08}", n).expect("key format");
            let mut iter = engine.scan(Bound::Included(&key_buf), Bound::Unbounded)?;
            for _ in 0..cfg.seek_nexts {
                if !iter.is_valid() {
                    break;
                }
                iter.next()?;
                total_nexts += 1;
            }
        }

        Ok(total_nexts)
    })();
    let elapsed = start.elapsed();

    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        handle
            .join()
            .map_err(|_| anyhow!("writer thread panicked"))?;
    }
    if let Some(err) = write_err.lock().take() {
        bail!("writer thread error: {err}");
    }

    let writes = wc.load(Ordering::Relaxed);
    let total_nexts = seek_result?;
    let counters = collect_counters(&engine)?;
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "seek_mixed",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            seeks: Some(cfg.seeks),
            seek_nexts: Some(cfg.seek_nexts),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed + 999),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.seeks as u64),
            ops_per_sec: Some(rate(cfg.seeks as u64, elapsed)),
            writes: Some(writes),
            total_nexts: Some(total_nexts),
            ..MeasurementResult::default()
        },
        collect_counter_delta(&baseline, &counters),
    )])
}

fn run_deleterandom(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "deleterandom";
    let path = prepare_path(cfg, workload)?;
    let options = cfg.build_options(false, false);
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_fixed_value(&engine, cfg.num, &vec![b'x'; cfg.value_size])?;
    let baseline = collect_counters(&engine)?;

    let mut rng = StdRng::seed_from_u64(cfg.seed);
    let mut key_buf = [0u8; 11];
    key_buf[..3].copy_from_slice(b"key");
    let start = Instant::now();
    for _ in 0..cfg.num {
        let n = rng.gen_range(0..cfg.num as u64);
        write!(&mut key_buf[3..], "{:08}", n).expect("key format");
        engine.delete(&key_buf)?;
    }
    let elapsed = start.elapsed();
    engine.drain_flush()?;
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "delete",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            ops: Some(cfg.num as u64),
            ops_per_sec: Some(rate(cfg.num as u64, elapsed)),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn run_compact(cfg: &HarnessConfig) -> Result<Vec<BenchMeasurement>> {
    let workload = "compact";
    let path = prepare_path(cfg, workload)?;
    let mut options = cfg.build_options(false, false);
    options.compaction_options = CompactionOptions::NoCompaction;
    let engine = KvEngine::open(&path, options.clone())?;
    let load_elapsed = populate_range(&engine, cfg.num, cfg.value_size)?;
    let baseline = collect_counters(&engine)?;

    let start = Instant::now();
    engine.force_full_compaction()?;
    let elapsed = start.elapsed();
    let counters = collect_counter_delta(&baseline, &collect_counters(&engine)?);
    engine.close()?;
    finalize_path(cfg, &path)?;

    Ok(vec![make_measurement(
        cfg,
        workload,
        "full_compaction",
        &options,
        MeasurementParams {
            num: Some(cfg.num),
            value_size: Some(cfg.value_size),
            seed: Some(cfg.seed),
            ..MeasurementParams::default()
        },
        MeasurementResult {
            load_elapsed_ms: Some(ms(load_elapsed)),
            measure_elapsed_ms: ms(elapsed),
            entries: Some(cfg.num as u64),
            ..MeasurementResult::default()
        },
        counters,
    )])
}

fn make_measurement(
    cfg: &HarnessConfig,
    workload: &str,
    measurement: impl Into<String>,
    options: &LsmStorageOptions,
    params: MeasurementParams,
    result: MeasurementResult,
    counters: MeasurementCounters,
) -> BenchMeasurement {
    let measurement = measurement.into();
    let record = MeasurementRecord {
        schema: schema_for_suite(cfg.suite),
        unix_epoch_ms: unix_epoch_ms(),
        run_id: cfg.run_id.clone(),
        workload: workload.to_string(),
        suite: cfg.suite,
        phase: None,
        measurement: measurement.clone(),
        preset: cfg.preset_name,
        engine: ENGINE_NAME,
        engine_options: engine_options_record(options),
        params,
        task: None,
        latency: None,
        throughput: None,
        result,
        validation: None,
        drain: None,
        golden_manifest: None,
        post_warmup_baseline: None,
        counter_snapshots: None,
        counters,
    };

    let summary = summary_for(&record);

    BenchMeasurement { record, summary }
}

fn summary_for(record: &MeasurementRecord) -> String {
    let mut summary = format!("{}/{}", record.workload, record.measurement);
    if let Some(num) = record.params.num {
        let _ = write!(summary, " num={num}");
    }
    if let Some(reads) = record.params.reads {
        let _ = write!(summary, " reads={reads}");
    }
    if let Some(duration) = record.params.duration_secs {
        let _ = write!(summary, " duration={}s", duration);
    }
    if let Some(version) = record.params.wal_format_version {
        let _ = write!(summary, " wal_format=v{version}");
    }
    if let Some(mode) = record.params.wal_io_mode {
        let _ = write!(summary, " wal_io={mode}");
    }
    if let Some(available) = record.params.wal_runtime_counters_available {
        let _ = write!(
            summary,
            " wal_runtime_counters={}",
            if available {
                "available"
            } else {
                "unavailable"
            }
        );
    }
    if let Some(value_size) = record.params.value_size {
        let _ = write!(summary, " value={}B", value_size);
    }
    let _ = write!(
        summary,
        " measure={:.2}ms",
        record.result.measure_elapsed_ms
    );
    if let Some(ops) = record.result.ops {
        let _ = write!(summary, " ops={ops}");
    }
    if let Some(rate) = record.result.ops_per_sec {
        let _ = write!(summary, " ops/s={:.0}", rate);
    }
    if let Some(entries) = record.result.entries {
        let _ = write!(summary, " entries={entries}");
    }
    if let Some(rate) = record.result.entries_per_sec {
        let _ = write!(summary, " entries/s={:.0}", rate);
    }
    if let Some(writes) = record.result.writes {
        let _ = write!(summary, " writes={writes}");
    }
    if let Some(rate) = record.result.writes_per_sec {
        let _ = write!(summary, " writes/s={:.0}", rate);
    }
    if let Some(reads) = record.result.reads {
        let _ = write!(summary, " reads={reads}");
    }
    if let Some(rate) = record.result.reads_per_sec {
        let _ = write!(summary, " reads/s={:.0}", rate);
    }
    if let Some(found) = record.result.found {
        let _ = write!(summary, " found={found}");
    }
    if let Some(nexts) = record.result.total_nexts {
        let _ = write!(summary, " nexts={nexts}");
    }
    if let Some(rounds) = record.result.gc_rounds {
        let _ = write!(summary, " gc_rounds={rounds}");
    }
    if let Some(shards) = record.result.parallel_scan_planned_shards {
        let _ = write!(summary, " shards={shards}");
    }
    if let (Some(max_rows), Some(min_rows)) = (
        record.result.parallel_scan_max_shard_rows,
        record.result.parallel_scan_min_shard_rows,
    ) {
        let _ = write!(summary, " shard_rows={}..{}", min_rows, max_rows);
    }
    if let (Some(max_ms), Some(min_ms)) = (
        record.result.parallel_scan_max_shard_elapsed_ms,
        record.result.parallel_scan_min_shard_elapsed_ms,
    ) {
        let _ = write!(summary, " shard_ms={:.2}..{:.2}", min_ms, max_ms);
    }
    if let Some(max_iters) = record.result.parallel_scan_max_active_iterators {
        let _ = write!(summary, " active_iters_max={max_iters}");
    }
    if let Some(wait_ms) = record.result.parallel_scan_coordinator_wait_ms {
        let _ = write!(summary, " coordinator_wait_ms={:.2}", wait_ms);
    }
    if let (Some(max_hits), Some(max_misses)) = (
        record.result.parallel_scan_max_shard_block_cache_hits,
        record.result.parallel_scan_max_shard_block_cache_misses,
    ) {
        let _ = write!(
            summary,
            " shard_cache_max_hits={} max_misses={}",
            max_hits, max_misses
        );
    }
    if let (Some(max_admitted), Some(max_rejected), Some(max_evicted)) = (
        record.result.parallel_scan_max_shard_cache_admitted,
        record.result.parallel_scan_max_shard_cache_rejected,
        record.result.parallel_scan_max_shard_cache_evicted,
    ) {
        let _ = write!(
            summary,
            " shard_cache_admitted={} rejected={} evicted={}",
            max_admitted, max_rejected, max_evicted
        );
    }
    if let (Some(max_block_loads), Some(max_sst_switches)) = (
        record.result.parallel_scan_max_shard_block_loads,
        record.result.parallel_scan_max_shard_sst_switches,
    ) {
        let _ = write!(
            summary,
            " shard_blocks_max={} shard_sst_switches_max={}",
            max_block_loads, max_sst_switches
        );
    }

    summary
}

fn collect_counters(engine: &KvEngine) -> Result<MeasurementCounters> {
    let cache = engine.cache_stats();
    let write_profile = engine.write_profile();
    let range = engine.range_tombstone_stats();
    let filters = engine.compaction_filter_stats();
    let parallel = engine.parallel_scan_stats();
    let vlog = engine.vlog_stats().ok();

    Ok(MeasurementCounters {
        block_cache_entry_count: cache.block_cache_entry_count,
        block_cache_hit_count: cache.block_cache_hit_count,
        block_cache_miss_count: cache.block_cache_miss_count,
        block_cache_admitted_count: cache.block_cache_admitted_count,
        block_cache_rejected_count: cache.block_cache_rejected_count,
        block_cache_evicted_count: cache.block_cache_evicted_count,
        wal_commit_groups: write_profile.wal_commit_groups,
        wal_commit_solo_groups: write_profile.wal_commit_solo_groups,
        wal_commit_buffers: write_profile.wal_commit_buffers,
        wal_commit_bytes: write_profile.wal_commit_bytes,
        value_cache_hit_count: cache.value_cache_hit_count,
        value_cache_miss_count: cache.value_cache_miss_count,
        vlog_total_bytes: vlog.as_ref().map(|s| s.vlog_total_bytes),
        vlog_file_count: vlog.as_ref().map(|s| s.vlog_file_count),
        vlog_gc_entries_rewritten: vlog.as_ref().map(|s| s.gc_entries_rewritten),
        vlog_gc_bytes_rewritten: vlog.as_ref().map(|s| s.gc_bytes_rewritten),
        vlog_gc_files_processed: vlog.as_ref().map(|s| s.gc_files_processed),
        compaction_filter_entries_eligible: filters.entries_eligible,
        compaction_filter_entries_dropped: filters.entries_dropped,
        compaction_filter_bytes_dropped: filters.bytes_dropped,
        compaction_filter_filters_active: filters.filters_active,
        range_tombstone_active_count: range.active_count,
        range_tombstone_immutable_count: range.immutable_count,
        range_tombstone_sst_count: range.sst_count,
        range_tombstone_total_sst_fragment_count: range.total_sst_fragment_count,
        parallel_scan_planned_scans: parallel.planned_scans,
        parallel_scan_single_shard_fallback_scans: parallel.single_shard_fallback_scans,
        parallel_scan_total_shards_planned: parallel.total_shards_planned,
        parallel_scan_rows_emitted: parallel.rows_emitted,
        parallel_scan_bytes_emitted: parallel.bytes_emitted,
    })
}

fn collect_counter_delta(
    before: &MeasurementCounters,
    after: &MeasurementCounters,
) -> MeasurementCounters {
    MeasurementCounters {
        block_cache_entry_count: after
            .block_cache_entry_count
            .saturating_sub(before.block_cache_entry_count),
        block_cache_hit_count: after
            .block_cache_hit_count
            .saturating_sub(before.block_cache_hit_count),
        block_cache_miss_count: after
            .block_cache_miss_count
            .saturating_sub(before.block_cache_miss_count),
        block_cache_admitted_count: after
            .block_cache_admitted_count
            .saturating_sub(before.block_cache_admitted_count),
        block_cache_rejected_count: after
            .block_cache_rejected_count
            .saturating_sub(before.block_cache_rejected_count),
        block_cache_evicted_count: after
            .block_cache_evicted_count
            .saturating_sub(before.block_cache_evicted_count),
        wal_commit_groups: after
            .wal_commit_groups
            .saturating_sub(before.wal_commit_groups),
        wal_commit_solo_groups: after
            .wal_commit_solo_groups
            .saturating_sub(before.wal_commit_solo_groups),
        wal_commit_buffers: after
            .wal_commit_buffers
            .saturating_sub(before.wal_commit_buffers),
        wal_commit_bytes: after
            .wal_commit_bytes
            .saturating_sub(before.wal_commit_bytes),
        value_cache_hit_count: after
            .value_cache_hit_count
            .saturating_sub(before.value_cache_hit_count),
        value_cache_miss_count: after
            .value_cache_miss_count
            .saturating_sub(before.value_cache_miss_count),
        vlog_total_bytes: diff_option_u64(before.vlog_total_bytes, after.vlog_total_bytes),
        vlog_file_count: diff_option_u32(before.vlog_file_count, after.vlog_file_count),
        vlog_gc_entries_rewritten: diff_option_u64(
            before.vlog_gc_entries_rewritten,
            after.vlog_gc_entries_rewritten,
        ),
        vlog_gc_bytes_rewritten: diff_option_u64(
            before.vlog_gc_bytes_rewritten,
            after.vlog_gc_bytes_rewritten,
        ),
        vlog_gc_files_processed: diff_option_u64(
            before.vlog_gc_files_processed,
            after.vlog_gc_files_processed,
        ),
        compaction_filter_entries_eligible: after
            .compaction_filter_entries_eligible
            .saturating_sub(before.compaction_filter_entries_eligible),
        compaction_filter_entries_dropped: after
            .compaction_filter_entries_dropped
            .saturating_sub(before.compaction_filter_entries_dropped),
        compaction_filter_bytes_dropped: after
            .compaction_filter_bytes_dropped
            .saturating_sub(before.compaction_filter_bytes_dropped),
        compaction_filter_filters_active: after
            .compaction_filter_filters_active
            .saturating_sub(before.compaction_filter_filters_active),
        range_tombstone_active_count: after
            .range_tombstone_active_count
            .saturating_sub(before.range_tombstone_active_count),
        range_tombstone_immutable_count: after
            .range_tombstone_immutable_count
            .saturating_sub(before.range_tombstone_immutable_count),
        range_tombstone_sst_count: after
            .range_tombstone_sst_count
            .saturating_sub(before.range_tombstone_sst_count),
        range_tombstone_total_sst_fragment_count: after
            .range_tombstone_total_sst_fragment_count
            .saturating_sub(before.range_tombstone_total_sst_fragment_count),
        parallel_scan_planned_scans: after
            .parallel_scan_planned_scans
            .saturating_sub(before.parallel_scan_planned_scans),
        parallel_scan_single_shard_fallback_scans: after
            .parallel_scan_single_shard_fallback_scans
            .saturating_sub(before.parallel_scan_single_shard_fallback_scans),
        parallel_scan_total_shards_planned: after
            .parallel_scan_total_shards_planned
            .saturating_sub(before.parallel_scan_total_shards_planned),
        parallel_scan_rows_emitted: after
            .parallel_scan_rows_emitted
            .saturating_sub(before.parallel_scan_rows_emitted),
        parallel_scan_bytes_emitted: after
            .parallel_scan_bytes_emitted
            .saturating_sub(before.parallel_scan_bytes_emitted),
    }
}

fn populate_range(engine: &KvEngine, num_entries: usize, value_size: usize) -> Result<Duration> {
    let value = vec![b'x'; value_size];
    let start = Instant::now();
    for i in 0..num_entries {
        engine.put(format!("key{:08}", i).as_bytes(), &value)?;
    }
    engine.drain_flush()?;

    Ok(start.elapsed())
}

fn populate_fixed_value(engine: &KvEngine, num_entries: usize, value: &[u8]) -> Result<Duration> {
    let start = Instant::now();
    for i in 0..num_entries {
        engine.put(format!("key{:08}", i).as_bytes(), value)?;
    }
    engine.drain_flush()?;

    Ok(start.elapsed())
}

fn prepare_path(cfg: &HarnessConfig, workload: &str) -> Result<PathBuf> {
    let path = cfg.path_for(workload);
    remove_path(&path)?;

    Ok(path)
}

fn finalize_path(cfg: &HarnessConfig, path: &Path) -> Result<()> {
    if cfg.cleanup {
        remove_path(path)?;
        remove_file_if_exists(&checkpoint_target_lock_path(path))?;

        if cfg.pitr {
            let repository = path.with_extension("pitr-repository");
            remove_path(&repository)?;
            remove_file_if_exists(&incremental_backup_init_lock_path(&repository))?;
        }
    }

    Ok(())
}

struct CleanupPathOnDrop<'a> {
    cfg: &'a HarnessConfig,
    path: &'a Path,
    armed: bool,
}

impl<'a> CleanupPathOnDrop<'a> {
    fn new(cfg: &'a HarnessConfig, path: &'a Path) -> Self {
        Self {
            cfg,
            path,
            armed: true,
        }
    }

    fn finalize(mut self) -> Result<()> {
        let result = finalize_path(self.cfg, self.path);
        self.armed = result.is_err();

        result
    }
}

impl Drop for CleanupPathOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed
            && let Err(error) = finalize_path(self.cfg, self.path)
        {
            eprintln!("write-perf cleanup failed: {error:#}");
        }
    }
}

fn remove_path(path: &Path) -> Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("failed to remove {}", path.display())),
    }
}

fn remove_file_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("failed to remove {}", path.display())),
    }
}

fn checkpoint_clone_source_path(target_path: &Path) -> PathBuf {
    let name = target_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "workload".to_string());

    target_path.with_file_name(format!(
        "{name}.golden-source-{}-{}.tmp",
        std::process::id(),
        unix_epoch_ms()
    ))
}

fn checkpoint_target_lock_path(target_path: &Path) -> PathBuf {
    let name = target_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "checkpoint".to_string());

    target_path.with_file_name(format!("{name}.checkpoint.lock"))
}

fn incremental_backup_init_lock_path(repository: &Path) -> PathBuf {
    let name = repository
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "pitr-repository".to_string());

    repository.with_file_name(format!(".{name}.incremental-backup.init.lock"))
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn rate(count: u64, duration: Duration) -> f64 {
    count as f64 / duration.as_secs_f64()
}

fn unix_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_millis() as u64
}

fn compaction_name(options: &CompactionOptions) -> &'static str {
    match options {
        CompactionOptions::NoCompaction => "none",
        CompactionOptions::Simple(_) => "simple",
        CompactionOptions::Leveled(_) => "leveled",
        CompactionOptions::Tiered(_) => "tiered",
    }
}

fn diff_option_u64(before: Option<u64>, after: Option<u64>) -> Option<u64> {
    match (before, after) {
        (Some(before), Some(after)) => Some(after.saturating_sub(before)),
        (None, Some(after)) => Some(after),
        _ => None,
    }
}

fn diff_option_u32(before: Option<u32>, after: Option<u32>) -> Option<u32> {
    match (before, after) {
        (Some(before), Some(after)) => Some(after.saturating_sub(before)),
        (None, Some(after)) => Some(after),
        _ => None,
    }
}

fn validate_operation_mix(spec: &str, period: usize) -> Result<()> {
    anyhow::ensure!(
        period > 0,
        "task.operation_mix_period must be greater than zero"
    );
    let mut total = 0.0f64;
    let mut entries = 0usize;
    for entry in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (name, value) = entry
            .split_once('=')
            .with_context(|| format!("invalid --operation-mix entry: {entry}"))?;
        anyhow::ensure!(!name.trim().is_empty(), "operation name must not be empty");
        let ratio: f64 = value
            .trim()
            .parse()
            .with_context(|| format!("invalid operation ratio for {}", name.trim()))?;
        anyhow::ensure!(
            ratio.is_finite(),
            "operation ratio for {} must be finite",
            name.trim()
        );
        anyhow::ensure!(
            (0.0..=1.0).contains(&ratio),
            "operation ratio for {} must be between 0 and 1",
            name.trim()
        );
        let slots = ratio * period as f64;
        anyhow::ensure!(
            (slots - slots.round()).abs() <= 1e-9,
            "operation ratio for {} is not representable by --operation-mix-period {}",
            name.trim(),
            period
        );
        total += ratio;
        entries += 1;
    }

    anyhow::ensure!(
        entries > 0,
        "--operation-mix must contain at least one entry"
    );
    anyhow::ensure!(
        (total - 1.0).abs() <= 1e-9,
        "--operation-mix ratios must sum to 1.0"
    );

    Ok(())
}

fn validate_single_operation_mix(
    spec: &str,
    period: usize,
    required_operation: &str,
    workload_kind: &str,
) -> Result<()> {
    validate_operation_mix(spec, period)?;

    let mut required_ratio = 0.0f64;
    for entry in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (name, value) = entry
            .split_once('=')
            .with_context(|| format!("invalid --operation-mix entry: {entry}"))?;
        let name = name.trim();
        let ratio: f64 = value
            .trim()
            .parse()
            .with_context(|| format!("invalid operation ratio for {name}"))?;
        anyhow::ensure!(
            matches!(name, "get" | "put" | "scan"),
            "{workload_kind} do not support {name} in --operation-mix"
        );
        if name == required_operation {
            required_ratio += ratio;
        } else {
            anyhow::ensure!(
                ratio == 0.0,
                "{workload_kind} require --operation-mix {required_operation}=1.0"
            );
        }
    }

    anyhow::ensure!(
        (required_ratio - 1.0).abs() <= 1e-9,
        "{workload_kind} require --operation-mix {required_operation}=1.0"
    );

    Ok(())
}

fn validate_read_only_operation_mix(spec: &str, period: usize) -> Result<()> {
    validate_single_operation_mix(spec, period, "get", "point read workloads")
}

fn validate_scan_only_operation_mix(spec: &str, period: usize) -> Result<()> {
    validate_single_operation_mix(spec, period, "scan", "range scan workloads")
}

fn validate_write_only_operation_mix(spec: &str, period: usize) -> Result<()> {
    validate_single_operation_mix(spec, period, "put", "write-only workloads")
}

fn validate_config(cfg: &HarnessConfig) -> Result<()> {
    anyhow::ensure!(cfg.num > 0, "--num must be > 0");
    anyhow::ensure!(cfg.reads > 0, "--reads must be > 0");
    anyhow::ensure!(cfg.duration_secs > 0, "--duration must be > 0");
    anyhow::ensure!(cfg.scan_num > 0, "--scan-num must be > 0");
    anyhow::ensure!(cfg.value_size > 0, "--value-size must be > 0");
    anyhow::ensure!(cfg.threads > 0, "--threads must be > 0");
    anyhow::ensure!(cfg.readers > 0, "--readers must be > 0");
    anyhow::ensure!(cfg.seeks > 0, "--seeks must be > 0");
    anyhow::ensure!(cfg.seek_nexts > 0, "--seek-nexts must be > 0");
    anyhow::ensure!(cfg.cache_capacity > 0, "--cache-capacity must be > 0");
    anyhow::ensure!(cfg.target_sst_size > 0, "--target-sst-size must be > 0");
    anyhow::ensure!(cfg.memtable_limit > 0, "--memtable-limit must be > 0");
    anyhow::ensure!(cfg.wal_batch_size > 0, "--wal-batch-size must be > 0");
    anyhow::ensure!(cfg.clients > 0, "--clients must be > 0");
    anyhow::ensure!(cfg.measurement_secs > 0, "--measurement-secs must be > 0");
    anyhow::ensure!(
        cfg.operation_mix_period > 0,
        "--operation-mix-period must be > 0"
    );
    anyhow::ensure!(cfg.scan_limit > 0, "--scan-limit must be > 0");
    anyhow::ensure!(
        cfg.transaction_hot_set > 0,
        "--transaction-hot-set must be > 0"
    );
    anyhow::ensure!(
        cfg.transaction_hot_set <= cfg.num,
        "--transaction-hot-set must be <= --num"
    );
    anyhow::ensure!(cfg.transaction_reads > 0, "--transaction-reads must be > 0");
    anyhow::ensure!(
        cfg.transaction_updates > 0,
        "--transaction-updates must be > 0"
    );
    if let Some(latency_sample_every) = cfg.latency_sample_every {
        anyhow::ensure!(
            latency_sample_every > 0,
            "--latency-sample-every must be > 0"
        );
    }
    if let Some(offered_rate) = cfg.offered_rate_ops_per_sec {
        anyhow::ensure!(offered_rate > 0, "--offered-rate-ops-per-sec must be > 0");
    }
    if let Some(settle_timeout_secs) = cfg.settle_timeout_secs {
        anyhow::ensure!(settle_timeout_secs > 0, "--settle-timeout-secs must be > 0");
    }
    anyhow::ensure!(
        !cfg.pitr || cfg.suite == Suite::Legacy,
        "--pitr supports only legacy WAL comparison workloads"
    );
    if let Some(format) = cfg.pitr_format {
        anyhow::ensure!(cfg.pitr, "--pitr-format requires --pitr");
        if format == PitrFormatArg::V8 {
            anyhow::ensure!(cfg!(target_os = "linux"), "PITR v8 requires Linux");
        }
        if format == PitrFormatArg::V6 && cfg.wal_io_mode_explicit {
            anyhow::ensure!(
                cfg.wal_io_mode == WalIoModeArg::Leader,
                "PITR v6 only supports --wal-io-mode leader"
            );
        }
    }
    if cfg.wal_sync_diagnostics {
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--wal-sync-diagnostics requires a bench build"
        );
        anyhow::ensure!(
            cfg.pitr
                && cfg.wal_io_mode == WalIoModeArg::Parallel
                && matches!(
                    cfg.pitr_format.unwrap_or(PitrFormatArg::V8),
                    PitrFormatArg::V7 | PitrFormatArg::V8
                ),
            "--wal-sync-diagnostics requires PITR V7 or V8 Parallel I/O"
        );
    }
    if cfg.wal_hol_diagnostics {
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--wal-hol-diagnostics requires a bench build"
        );
        anyhow::ensure!(
            cfg.pitr_format.unwrap_or(PitrFormatArg::V8) == PitrFormatArg::V8
                && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--wal-hol-diagnostics requires PITR V8 Parallel I/O"
        );
    }
    if cfg.wal_durability_cycle_trace {
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--wal-durability-cycle-trace requires a bench build"
        );
        anyhow::ensure!(
            cfg.pitr
                && cfg.pitr_format.unwrap_or(PitrFormatArg::V8) == PitrFormatArg::V8
                && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--wal-durability-cycle-trace requires PITR V8 Parallel I/O"
        );
        anyhow::ensure!(
            cfg.wal_durability_cycle_client_sample_every > 0,
            "--wal-durability-cycle-client-sample-every must be greater than zero"
        );
    }
    if cfg.wal_completion_timeline {
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--wal-completion-timeline requires a bench build"
        );
        anyhow::ensure!(
            matches!(
                cfg.pitr_format.unwrap_or(PitrFormatArg::V8),
                PitrFormatArg::V7 | PitrFormatArg::V8
            ) && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--wal-completion-timeline requires PITR V7 or V8 Parallel I/O"
        );
    }
    if let Some(sample_every) = cfg.wal_completion_timeline_sample_every {
        anyhow::ensure!(
            sample_every > 0,
            "--wal-completion-timeline-sample-every must be greater than zero"
        );
        anyhow::ensure!(
            cfg.wal_completion_timeline,
            "--wal-completion-timeline-sample-every requires --wal-completion-timeline"
        );
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--wal-completion-timeline-sample-every requires a bench build"
        );
    }
    if let Some(sample_every) = cfg.wal_v8_durability_sample_every {
        anyhow::ensure!(
            sample_every > 0,
            "--wal-v8-durability-sample-every must be greater than zero"
        );
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--wal-v8-durability-sample-every requires a bench build"
        );
        anyhow::ensure!(
            cfg.pitr_format.unwrap_or(PitrFormatArg::V8) == PitrFormatArg::V8
                && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--wal-v8-durability-sample-every requires PITR V8 Parallel I/O"
        );
    }
    if let Some(sample_every) = cfg.wal_cpu_attribution_sample_every {
        anyhow::ensure!(
            sample_every > 0,
            "--wal-cpu-attribution-sample-every must be greater than zero"
        );
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--wal-cpu-attribution-sample-every requires a bench build"
        );
        anyhow::ensure!(
            cfg.pitr
                && matches!(
                    cfg.pitr_format.unwrap_or(PitrFormatArg::V8),
                    PitrFormatArg::V7 | PitrFormatArg::V8
                )
                && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--wal-cpu-attribution-sample-every requires PITR V7/V8 Parallel I/O"
        );
    }
    if cfg.producer_stage_probe_sample_every.is_some() {
        anyhow::ensure!(
            cfg.producer_stage_probe.is_some(),
            "--producer-stage-probe-sample-every requires --producer-stage-probe"
        );
    }
    if let Some(stage_name) = cfg.producer_stage_probe.as_deref() {
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--producer-stage-probe requires a bench build"
        );
        let sample_every = cfg.producer_stage_probe_sample_every.unwrap_or(256);
        anyhow::ensure!(
            sample_every > 0,
            "--producer-stage-probe-sample-every must be greater than zero"
        );
        anyhow::ensure!(
            cfg.pitr
                && cfg.pitr_format.unwrap_or(PitrFormatArg::V8) == PitrFormatArg::V8
                && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--producer-stage-probe requires PITR V8 Parallel I/O"
        );
        #[cfg(feature = "bench")]
        anyhow::ensure!(
            kv_engine_wrapper::mem_table::ProducerStageProbe::parse(stage_name).is_some(),
            "unknown --producer-stage-probe `{stage_name}`; expected one of: {}",
            kv_engine_wrapper::mem_table::ProducerStageProbe::ALL_NAMES.join(", ")
        );
        #[cfg(not(feature = "bench"))]
        let _ = stage_name;
    }
    if let Some(sample_every) = cfg.mutex_lock_sample_every {
        anyhow::ensure!(
            sample_every > 0,
            "--mutex-lock-sample-every must be greater than zero"
        );
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--mutex-lock-sample-every requires a bench build"
        );
        anyhow::ensure!(
            cfg.pitr
                && matches!(
                    cfg.pitr_format.unwrap_or(PitrFormatArg::V8),
                    PitrFormatArg::V7 | PitrFormatArg::V8
                )
                && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--mutex-lock-sample-every requires PITR V7/V8 Parallel I/O"
        );
    }
    if let Some(sample_every) = cfg.alloc_sample_every {
        anyhow::ensure!(
            sample_every > 0,
            "--alloc-sample-every must be greater than zero"
        );
        anyhow::ensure!(
            cfg!(feature = "bench-alloc"),
            "--alloc-sample-every requires building write-perf with --features bench-alloc"
        );
        anyhow::ensure!(
            !cfg.prepare_golden,
            "--alloc-sample-every cannot be used with --prepare-golden"
        );
    }
    if let Some(sample_every) = cfg.mvcc_publication_sample_every {
        anyhow::ensure!(
            sample_every > 0,
            "--mvcc-publication-sample-every must be greater than zero"
        );
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--mvcc-publication-sample-every requires a bench build"
        );
    }
    if let Some(limit) = cfg.commit_order_trace_limit {
        anyhow::ensure!(
            limit > 0
                && limit
                    <= kv_engine_wrapper::mem_table::WriteProfile::MAX_COMMIT_ORDER_TRACE_RECORDS,
            "--commit-order-trace-limit must be between 1 and the bounded record cap"
        );
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "--commit-order-trace-limit requires a bench build"
        );
        anyhow::ensure!(
            cfg!(target_os = "linux"),
            "--commit-order-trace-limit requires Linux"
        );
        anyhow::ensure!(cfg.pitr, "--commit-order-trace-limit requires PITR");
        anyhow::ensure!(
            matches!(
                cfg.pitr_format.unwrap_or(PitrFormatArg::V8),
                PitrFormatArg::V7 | PitrFormatArg::V8
            ),
            "--commit-order-trace-limit requires PITR V7 or V8"
        );
        anyhow::ensure!(
            cfg.wal_io_mode == WalIoModeArg::Parallel,
            "--commit-order-trace-limit requires parallel WAL I/O"
        );
    }
    if cfg.prepare_golden || cfg.golden_path.is_some() || cfg.clone_golden {
        anyhow::ensure!(
            cfg.suite == Suite::SteadyState,
            "golden dataset options require --suite steady-state"
        );
    }
    if cfg.prepare_golden {
        anyhow::ensure!(
            cfg.golden_path.is_some(),
            "--prepare-golden requires --golden-path"
        );
        anyhow::ensure!(
            !cfg.clone_golden,
            "--prepare-golden cannot be combined with --clone-golden"
        );
    }
    if cfg.clone_golden {
        anyhow::ensure!(
            cfg.golden_path.is_some(),
            "--clone-golden requires --golden-path"
        );
    }
    if cfg.golden_path.is_some() && !cfg.prepare_golden && !cfg.clone_golden {
        bail!("--golden-path requires either --prepare-golden or --clone-golden");
    }
    if let Some(operation_mix) = &cfg.operation_mix {
        validate_operation_mix(operation_mix, cfg.operation_mix_period)?;
    }

    Ok(())
}

fn validate_run_mode(cfg: &HarnessConfig, bench_arg: Option<&str>) -> Result<()> {
    anyhow::ensure!(
        !(cfg.prepare_golden && bench_arg.is_some()),
        "--prepare-golden does not support --bench"
    );

    if cfg.wal_cpu_attribution_sample_every.is_some() {
        anyhow::ensure!(
            matches!(bench_arg, Some("wal_concurrent" | "wal_async_point")),
            "--wal-cpu-attribution-sample-every requires --bench wal_concurrent or wal_async_point"
        );
        if bench_arg == Some("wal_async_point") {
            anyhow::ensure!(
                cfg.pitr_format.unwrap_or(PitrFormatArg::V8) == PitrFormatArg::V8,
                "--wal-cpu-attribution-sample-every with --bench wal_async_point requires PITR V8"
            );
        }
    }
    if let Some(stage_name) = cfg.producer_stage_probe.as_deref() {
        anyhow::ensure!(
            matches!(bench_arg, Some("wal_concurrent" | "wal_async_point")),
            "--producer-stage-probe requires --bench wal_concurrent or wal_async_point"
        );
        if stage_name == "mvcc_publish_commit_ts" {
            anyhow::ensure!(
                bench_arg == Some("wal_async_point"),
                "--producer-stage-probe mvcc_publish_commit_ts requires --bench wal_async_point"
            );
        }
    }
    if cfg.offered_rate_ops_per_sec.is_some() {
        anyhow::ensure!(
            bench_arg == Some("wal_concurrent"),
            "--offered-rate-ops-per-sec requires --bench wal_concurrent"
        );
    }

    let extent_mode = std::env::var_os(WAL_V8_EXTENT_PREPARATION_ENV);
    let extent_bytes = std::env::var_os(WAL_V8_EXTENT_PREPARATION_BYTES_ENV);
    validate_v8_extent_preparation(cfg, extent_mode.as_deref(), extent_bytes.as_deref())?;

    Ok(())
}

fn validate_v8_extent_preparation(
    cfg: &HarnessConfig,
    extent_mode: Option<&std::ffi::OsStr>,
    extent_bytes: Option<&std::ffi::OsStr>,
) -> Result<()> {
    if extent_mode.is_some() || extent_bytes.is_some() {
        anyhow::ensure!(
            cfg!(feature = "bench"),
            "V8 extent preparation requires a bench build"
        );
        anyhow::ensure!(
            cfg.pitr_format.unwrap_or(PitrFormatArg::V8) == PitrFormatArg::V8
                && cfg.wal_io_mode == WalIoModeArg::Parallel,
            "V8 extent preparation requires PITR V8 Parallel I/O"
        );
        let extent_mode = extent_mode.context(
            "TOYKV_BENCH_V8_EXTENT_PREP requires `fallocate`, `initialize`, `sliding-fallocate`, `sliding-initialize`, `sliding-lookahead`, or `sliding-point-lookahead`",
        )?;
        anyhow::ensure!(
            matches!(
                extent_mode.to_str(),
                Some(
                    "fallocate"
                        | "initialize"
                        | "sliding-fallocate"
                        | "sliding-initialize"
                        | "sliding-lookahead"
                        | "sliding-point-lookahead"
                )
            ),
            "TOYKV_BENCH_V8_EXTENT_PREP must be `fallocate`, `initialize`, `sliding-fallocate`, `sliding-initialize`, `sliding-lookahead`, or `sliding-point-lookahead`"
        );
        let extent_bytes = extent_bytes
            .context("TOYKV_BENCH_V8_EXTENT_PREP_BYTES is required with extent preparation")?;
        let extent_bytes = extent_bytes
            .to_str()
            .context("TOYKV_BENCH_V8_EXTENT_PREP_BYTES is not valid UTF-8")?
            .parse::<u64>()
            .context("TOYKV_BENCH_V8_EXTENT_PREP_BYTES must be an unsigned integer")?;
        anyhow::ensure!(
            extent_bytes > 0 && extent_bytes.is_multiple_of(WAL_V8_EXTENT_PREPARATION_CHUNK_BYTES),
            "TOYKV_BENCH_V8_EXTENT_PREP_BYTES must be a positive multiple of {}",
            WAL_V8_EXTENT_PREPARATION_CHUNK_BYTES
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_ring_suppresses_only_implicit_durability_sampling() {
        let v8_parallel = WalRunInfo {
            format_version: 8,
            io_mode: "parallel",
            v8_data_backend: None,
            v8_max_inflight_tickets: None,
            v8_header_flags: None,
            v8_native_prep_permits: None,
            v8_native_direct_tokio_point: None,
            v8_native_batch_sequencer: None,
            v8_native_batch_sequencer_max: None,
            pitr_max_segment_bytes: None,
            pitr_max_unarchived_bytes: None,
            pitr_wal_lane_count: None,
        };
        assert_eq!(
            effective_wal_v8_durability_sample_every(None, Some(128), v8_parallel, true),
            None,
            "CPU attribution alone must not implicitly request unsupported ring sampling"
        );
        assert_eq!(
            effective_wal_v8_durability_sample_every(None, Some(128), v8_parallel, false),
            Some(128)
        );
        assert_eq!(
            effective_wal_v8_durability_sample_every(Some(64), Some(128), v8_parallel, true),
            Some(64),
            "an explicitly requested interval must still reach the unsupported-mode validator"
        );
        assert_eq!(
            effective_wal_v8_durability_sample_every(
                None,
                Some(128),
                WalRunInfo {
                    format_version: 7,
                    io_mode: "parallel",
                    v8_data_backend: None,
                    v8_max_inflight_tickets: None,
                    v8_header_flags: None,
                    v8_native_prep_permits: None,
                    v8_native_direct_tokio_point: None,
                    v8_native_batch_sequencer: None,
                    v8_native_batch_sequencer_max: None,
                    pitr_max_segment_bytes: None,
                    pitr_max_unarchived_bytes: None,
                    pitr_wal_lane_count: None,
                },
                false,
            ),
            None
        );
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sliding_extent_preparation_is_accepted_by_run_mode_validation() {
        let args = Args::try_parse_from(["write-perf", "--pitr"]).expect("parse PITR args");
        let cfg = HarnessConfig::from_args(args);

        for mode in [
            "sliding-fallocate",
            "sliding-initialize",
            "sliding-lookahead",
            "sliding-point-lookahead",
        ] {
            for window_bytes in [1 << 20, 4 << 20] {
                let window_bytes = window_bytes.to_string();
                validate_v8_extent_preparation(
                    &cfg,
                    Some(std::ffi::OsStr::new(mode)),
                    Some(std::ffi::OsStr::new(&window_bytes)),
                )
                .expect("accept aligned sliding preparation window");
            }
        }

        assert!(
            validate_v8_extent_preparation(
                &cfg,
                Some(std::ffi::OsStr::new("sliding-fallocate")),
                Some(std::ffi::OsStr::new("1025")),
            )
            .is_err()
        );
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sliding_extent_progress_does_not_mark_io_handles_unstable() {
        let start = WalIoDiagnosticsRecord {
            sliding_extent_preparation: Some(WalV8SlidingExtentPreparationRecord {
                mode: "sliding-fallocate",
                start_offset: 4096,
                max_file_size: 1 << 20,
                window_bytes: 1 << 17,
                initialization_chunk_bytes: 1 << 17,
                prepared_end: 4096,
                allocated_end: 4096,
                fallocate_calls: 0,
                allocated_bytes: 0,
                initialization_chunks: 0,
                initialized_bytes: 0,
                elapsed_ns: 0,
                fallocate_elapsed_ns: 0,
                initialization_elapsed_ns: 0,
                wait_calls: 0,
                wait_ns: 0,
                lookahead_check_calls: 0,
                extent_policy_entries_scanned: 0,
                extent_policy_map_max_entries: 0,
                lookahead_worker_cpu_ns: 0,
                extent_policy_storage: "vec",
                extent_policy_scan_diagnostics_enabled: false,
            }),
            ..WalIoDiagnosticsRecord::default()
        };
        let mut end = start.clone();
        end.dedicated_durability_diagnostics_enabled = true;
        assert!(!start.stable_with(&end));
        end.dedicated_durability_diagnostics_enabled = false;

        let preparation = end
            .sliding_extent_preparation
            .as_mut()
            .expect("sliding prep should be recorded");
        preparation.prepared_end += preparation.window_bytes;
        preparation.fallocate_calls = 1;
        preparation.allocated_bytes = preparation.window_bytes;
        preparation.elapsed_ns = 100;

        assert!(start.stable_with(&end));

        end.sliding_extent_preparation
            .as_mut()
            .expect("sliding prep should be recorded")
            .window_bytes *= 2;
        assert!(!start.stable_with(&end));
    }

    #[test]
    fn pitr_benchmark_retries_only_unadmitted_barrier_rejections() {
        let mut attempts = 0;
        let mut operation = || {
            attempts += 1;

            if attempts == 1 {
                Err(anyhow!(PITR_ADMISSION_BARRIER_ERROR).context("write batch rejected"))
            } else {
                Ok(42)
            }
        };

        let result =
            with_pitr_admission_retry_budget(true, Duration::from_millis(100), &mut operation)
                .expect("retry after the PITR cutoff reopens");
        assert_eq!(result, 42);
        assert_eq!(attempts, 2);

        let mut attempts = 0;
        let mut operation = || {
            attempts += 1;

            Err::<(), _>(anyhow!(PITR_ADMISSION_BARRIER_ERROR))
        };
        assert!(
            with_pitr_admission_retry_budget(false, Duration::from_millis(100), &mut operation,)
                .is_err()
        );
        assert_eq!(attempts, 1);

        let mut attempts = 0;
        let mut operation = || {
            attempts += 1;

            Err::<(), _>(anyhow!("unrelated write failure"))
        };
        assert!(
            with_pitr_admission_retry_budget(true, Duration::from_millis(100), &mut operation,)
                .is_err()
        );
        assert_eq!(attempts, 1);
    }

    #[test]
    fn pitr_benchmark_barrier_retry_has_a_deadline() {
        let mut operation = || Err::<(), _>(anyhow!(PITR_ADMISSION_BARRIER_ERROR));
        let error =
            with_pitr_admission_retry_budget(true, Duration::from_millis(3), &mut operation)
                .expect_err("a barrier that never reopens must stop retrying");

        assert!(error.to_string().contains("did not reopen"));
        assert!(
            error
                .chain()
                .any(|cause| cause.to_string() == PITR_ADMISSION_BARRIER_ERROR)
        );
    }

    fn legacy_cfg() -> HarnessConfig {
        HarnessConfig::from_args(Args::try_parse_from(["write-perf"]).expect("parse args"))
    }

    fn steady_state_cfg() -> HarnessConfig {
        HarnessConfig::from_args(
            Args::try_parse_from(["write-perf", "--suite", "steady-state"]).expect("parse args"),
        )
    }

    fn steady_state_schema_cfg() -> HarnessConfig {
        HarnessConfig::from_args(
            Args::try_parse_from(["write-perf", "--suite", "steady-state", "--num", "1000"])
                .expect("parse args"),
        )
    }

    #[test]
    fn pitr_workload_limits_cover_large_values_and_keep_small_value_budgets() {
        let mut cfg = legacy_cfg();
        cfg.num = 20_000;
        cfg.value_size = 1024;
        let (segment, budget) =
            pitr_workload_limits_for_lanes(&cfg, 1, 1).expect("size small-value workload");
        assert!(segment > 8192 + 20_000 * 8192);
        assert_eq!(budget, segment * 5);

        cfg.value_size = 16 * 1024;
        let (segment, budget) =
            pitr_workload_limits_for_lanes(&cfg, 1, 1).expect("size large-value workload");
        // Each logical batch spans five DATA frames and needs its own FRONTIER.
        assert!(segment > 8192 + 20_000 * 24 * 1024);
        assert!(budget >= segment);

        cfg.num = 1;
        cfg.value_size = 1024;
        assert_eq!(
            pitr_workload_limits_for_lanes(&cfg, 1, 1).expect("keep minimum budget"),
            (256 * 1024 * 1024, 5 * 256 * 1024 * 1024)
        );
    }

    #[test]
    fn pitr_workload_limits_include_fixed_frames_and_fragment_boundaries() {
        let mut cfg = legacy_cfg();
        cfg.num = 32_768;
        cfg.threads = 1;
        cfg.value_size = 1024;
        let (segment, _) =
            pitr_workload_limits_for_lanes(&cfg, 1, 1).expect("cover single-writer frame pairs");
        // The old 256 MiB bound omitted the file header and generation-zero marker.
        assert!(segment > 8192 + 32_768 * 8192);

        cfg.value_size = 3950;
        let (segment, _) =
            pitr_workload_limits_for_lanes(&cfg, 1, 1).expect("cover DATA payload boundary");
        // Logical framing pushes this value past the 4008-byte fragment capacity.
        assert!(segment > 8192 + 32_768 * 12_288);
    }

    #[test]
    fn pitr_workload_limits_reject_oversized_puts_but_admit_batched_runs() {
        let mut cfg = legacy_cfg();
        cfg.pitr = true;
        cfg.num = 200_000;
        let workloads =
            select_workloads(Some("wal_concurrent"), &cfg).expect("select put comparison");
        let error = validate_selected_workloads(&cfg, &workloads).expect_err("reject before setup");
        assert!(error.to_string().contains("1 GiB WAL limit"));

        let workloads =
            select_workloads(Some("wal_batch_concurrent"), &cfg).expect("select batch comparison");
        validate_selected_workloads(&cfg, &workloads).expect("batching fits the same entry count");
        let (segment, _) =
            pitr_workload_limits_for_lanes(&cfg, cfg.wal_batch_size, 1).expect("size batched run");
        assert!(segment <= 1 << 30);
    }

    #[test]
    fn pitr_workload_limits_reject_unrepresentable_encoded_sizes() {
        let mut cfg = legacy_cfg();
        cfg.value_size = usize::MAX;
        cfg.num = usize::MAX;
        assert!(pitr_workload_limits_for_lanes(&cfg, 1, 1).is_err());
    }

    #[test]
    fn pitr_workload_limits_scales_default_budget_by_lane_count_and_validates_override() {
        let mut cfg = legacy_cfg();
        cfg.pitr = true;
        cfg.pitr_max_segment_bytes = Some(256 * 1024 * 1024);

        let (seg1, bud1) =
            pitr_workload_limits_for_lanes(&cfg, 1, 1).expect("single lane default budget");
        assert_eq!((seg1, bud1), (256 * 1024 * 1024, 5 * 256 * 1024 * 1024));

        let (seg4, bud4) =
            pitr_workload_limits_for_lanes(&cfg, 1, 4).expect("four lane scaled budget");
        assert_eq!((seg4, bud4), (256 * 1024 * 1024, 20 * 256 * 1024 * 1024));

        cfg.pitr_max_unarchived_bytes = Some(8 * 256 * 1024 * 1024);
        assert_eq!(
            pitr_workload_limits_for_lanes(&cfg, 1, 4).expect("exact min override"),
            (256 * 1024 * 1024, 8 * 256 * 1024 * 1024)
        );

        cfg.pitr_max_unarchived_bytes = Some(0);
        assert!(pitr_workload_limits_for_lanes(&cfg, 1, 4).is_err());

        cfg.pitr_max_unarchived_bytes = Some(8 * 256 * 1024 * 1024 - 1);
        assert!(pitr_workload_limits_for_lanes(&cfg, 1, 4).is_err());

        assert_eq!(resolve_pitr_wal_lane_count(None).unwrap(), 1);
        assert_eq!(resolve_pitr_wal_lane_count(Some("4")).unwrap(), 4);
        assert_eq!(resolve_pitr_wal_lane_count(Some(" 16 ")).unwrap(), 16);
        assert!(resolve_pitr_wal_lane_count(Some("")).is_err());
        assert!(resolve_pitr_wal_lane_count(Some("0")).is_err());
        assert!(resolve_pitr_wal_lane_count(Some("17")).is_err());
        assert!(resolve_pitr_wal_lane_count(Some("abc")).is_err());
    }

    #[test]
    fn pitr_rejects_golden_preparation_before_setup() {
        let cfg = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--suite",
                "steady-state",
                "--prepare-golden",
                "--golden-path",
                "unused-golden",
                "--pitr",
                "--pitr-format",
                "v7",
            ])
            .expect("parse conflicting PITR golden preparation"),
        );
        let error = validate_config(&cfg).expect_err("reject before golden preparation");
        assert!(
            error
                .to_string()
                .contains("--pitr supports only legacy WAL")
        );
    }

    #[test]
    fn pitr_cleanup_guard_removes_setup_artifacts_but_respects_no_cleanup() {
        let tmp = tempfile::tempdir().expect("create temporary directory");
        let path = tmp.path().join("wal_concurrent");
        let repository = path.with_extension("pitr-repository");
        let init_lock = incremental_backup_init_lock_path(&repository);
        fs::create_dir(&path).expect("create benchmark database");
        fs::create_dir(&repository).expect("create PITR repository");
        fs::write(&init_lock, b"").expect("create repository init lock");

        let mut cfg = legacy_cfg();
        cfg.pitr = true;
        {
            let _cleanup = CleanupPathOnDrop::new(&cfg, &path);
        }
        assert!(!path.exists());
        assert!(!repository.exists());
        assert!(!init_lock.exists());

        fs::create_dir(&path).expect("recreate benchmark database");
        fs::create_dir(&repository).expect("recreate PITR repository");
        fs::write(&init_lock, b"").expect("recreate repository init lock");
        cfg.cleanup = false;
        {
            let _cleanup = CleanupPathOnDrop::new(&cfg, &path);
        }
        assert!(path.exists());
        assert!(repository.exists());
        assert!(init_lock.exists());
    }

    #[test]
    fn pitr_format_controls_select_scheduler_without_relabeling_v7() {
        let cfg = legacy_cfg();
        assert_eq!(cfg.wal_io_mode, WalIoModeArg::Parallel);
        assert_eq!(cfg.num, 200_000);
        validate_run_mode(&cfg, None).expect("default mode supports ordinary workloads");

        let args = Args::try_parse_from(["write-perf", "--wal-io-mode", "leader"])
            .expect("parse explicit leader control");
        assert_eq!(
            HarnessConfig::from_args(args).wal_io_mode,
            WalIoModeArg::Leader
        );

        let pitr_default = HarnessConfig::from_args(
            Args::try_parse_from(["write-perf", "--pitr"]).expect("parse default PITR format"),
        );
        assert_eq!(pitr_default.wal_io_mode, WalIoModeArg::Parallel);
        assert_eq!(pitr_default.num, 20_000);
        assert_eq!(pitr_default.pitr_format, None);
        assert_eq!(
            pitr_default.build_options(true, false).pitr_writer_format,
            kv_engine::pitr::api::PitrWriterFormat::V8
        );
        validate_config(&pitr_default).expect("default PITR v8 uses parallel");
        validate_run_mode(&pitr_default, Some("wal_concurrent"))
            .expect("PITR comparison mode is valid");
        let workloads = select_workloads(Some("wal_concurrent"), &pitr_default)
            .expect("select default PITR comparison");
        validate_selected_workloads(&pitr_default, &workloads).expect("default PITR workload fits");

        let v6 = HarnessConfig::from_args(
            Args::try_parse_from(["write-perf", "--pitr", "--pitr-format", "v6"])
                .expect("parse explicit v6 control"),
        );
        assert_eq!(v6.wal_io_mode, WalIoModeArg::Leader);
        assert_eq!(v6.pitr_format, Some(PitrFormatArg::V6));
        validate_config(&v6).expect("v6 control defaults to its actual Leader mode");

        let conflicting_v6 = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v6",
                "--wal-io-mode",
                "parallel",
            ])
            .expect("parse conflicting v6 scheduler"),
        );
        assert!(
            validate_config(&conflicting_v6)
                .unwrap_err()
                .to_string()
                .contains("v6 only supports")
        );

        let v7_leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-io-mode",
                "leader",
            ])
            .expect("parse v7 Leader comparison"),
        );
        assert_eq!(v7_leader.wal_io_mode, WalIoModeArg::Leader);
        validate_config(&v7_leader).expect("v7 supports the explicit Leader comparison");

        let v8_parallel = HarnessConfig::from_args(
            Args::try_parse_from(["write-perf", "--pitr", "--pitr-format", "v8"])
                .expect("parse explicit v8 comparison"),
        );
        assert_eq!(v8_parallel.wal_io_mode, WalIoModeArg::Parallel);
        assert_eq!(v8_parallel.pitr_format, Some(PitrFormatArg::V8));
        assert_eq!(v8_parallel.pitr_format.map(PitrFormatArg::version), Some(8));
        if cfg!(target_os = "linux") {
            validate_config(&v8_parallel).expect("v8 supports the default Parallel mode");
        } else {
            assert!(
                validate_config(&v8_parallel)
                    .unwrap_err()
                    .to_string()
                    .contains("PITR v8 requires Linux")
            );
        }

        let v8_leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal-io-mode",
                "leader",
            ])
            .expect("parse v8 Leader comparison"),
        );
        assert_eq!(v8_leader.wal_io_mode, WalIoModeArg::Leader);
        if cfg!(target_os = "linux") {
            validate_config(&v8_leader).expect("v8 supports the explicit Leader comparison");
        } else {
            assert!(
                validate_config(&v8_leader)
                    .unwrap_err()
                    .to_string()
                    .contains("PITR v8 requires Linux")
            );
        }
        assert_eq!(
            WalRunInfo {
                format_version: 8,
                io_mode: "leader",
                v8_data_backend: None,
                v8_max_inflight_tickets: None,
                v8_header_flags: None,
                v8_native_prep_permits: None,
                v8_native_direct_tokio_point: None,
                v8_native_batch_sequencer: None,
                v8_native_batch_sequencer_max: None,
                pitr_max_segment_bytes: None,
                pitr_max_unarchived_bytes: None,
                pitr_wal_lane_count: None,
            }
            .runtime_counters_available(),
            cfg!(feature = "bench")
        );

        assert!(Args::try_parse_from(["write-perf", "--pitr-format", "v6"]).is_err());
    }

    fn wal_run_info_for(format_version: u16, io_mode: &'static str) -> WalRunInfo {
        WalRunInfo {
            format_version,
            io_mode,
            v8_data_backend: None,
            v8_max_inflight_tickets: None,
            v8_header_flags: None,
            v8_native_prep_permits: None,
            v8_native_direct_tokio_point: None,
            v8_native_batch_sequencer: None,
            v8_native_batch_sequencer_max: None,
            pitr_max_segment_bytes: None,
            pitr_max_unarchived_bytes: None,
            pitr_wal_lane_count: None,
        }
    }

    #[test]
    fn v9_wal_run_info_supports_runtime_counters_and_v8_diagnostics() {
        for version in [4, 7, 8, 9] {
            assert_eq!(
                wal_run_info_for(version, "parallel").runtime_counters_available(),
                cfg!(feature = "bench"),
                "unexpected runtime_counters_available for WAL v{version}"
            );
        }
        for version in [3, 10] {
            assert!(!wal_run_info_for(version, "parallel").runtime_counters_available());
        }

        assert!(wal_run_info_for(8, "parallel").supports_v8_diagnostics());
        assert!(wal_run_info_for(9, "parallel").supports_v8_diagnostics());
        for version in [4, 7, 10] {
            assert!(!wal_run_info_for(version, "parallel").supports_v8_diagnostics());
        }

        let v9_parallel = wal_run_info_for(9, "parallel");
        assert_eq!(
            effective_wal_v8_durability_sample_every(None, Some(128), v9_parallel, true),
            None
        );
        assert_eq!(
            effective_wal_v8_durability_sample_every(None, Some(128), v9_parallel, false),
            Some(128)
        );
        assert_eq!(
            effective_wal_v8_durability_sample_every(Some(64), Some(128), v9_parallel, true),
            Some(64)
        );
    }

    #[cfg(feature = "bench")]
    #[test]
    fn v9_wal_diagnostics_records_emit_v8_compatible_fields() {
        let tmp = tempfile::tempdir().expect("create temporary directory");
        let options = legacy_cfg().build_options(true, false);
        let engine = KvEngine::open_with_wal_io_mode(tmp.path(), options, WalIoMode::Leader)
            .expect("open benchmark engine");

        let v9_parallel = wal_run_info_for(9, "parallel");
        assert!(wal_v8_digest_record(&engine, v9_parallel).is_some());
        let v9_pipeline =
            wal_pipeline_record(&engine, false, true, true, false, v9_parallel, None, None)
                .expect("build V9 pipeline record")
                .expect("V9 pipeline record should be emitted");
        assert!(v9_pipeline.v8_completion_timeline.is_some());
        assert!(v9_pipeline.v8_data_submit_order.is_some());
        assert!(v9_pipeline.v8_point_direct_frame_enabled.is_some());
        assert_eq!(v9_pipeline.v8_hol_diagnostics_enabled, Some(true));

        let v7_parallel = wal_run_info_for(7, "parallel");
        assert!(wal_v8_digest_record(&engine, v7_parallel).is_none());
        let v7_pipeline =
            wal_pipeline_record(&engine, false, true, true, false, v7_parallel, None, None)
                .expect("build V7 pipeline record")
                .expect("V7 pipeline record should be emitted");
        assert!(v7_pipeline.v8_completion_timeline.is_none());
        assert!(v7_pipeline.v8_data_submit_order.is_none());
        assert!(v7_pipeline.v8_point_direct_frame_enabled.is_none());
        assert!(v7_pipeline.v8_hol_diagnostics_enabled.is_none());

        let v10_parallel = wal_run_info_for(10, "parallel");
        assert!(wal_v8_digest_record(&engine, v10_parallel).is_none());
        assert!(
            wal_pipeline_record(&engine, false, true, true, false, v10_parallel, None, None)
                .expect("build V10 pipeline record")
                .is_none()
        );
    }

    #[cfg(all(feature = "bench", target_os = "linux"))]
    #[test]
    fn v9_wal_is_accepted_by_cpu_affinity_format_guard() {
        for version in [7, 8, 9] {
            bench_cpu_affinity::validate_format_version(version)
                .expect("V7/V8/V9 should be accepted by CPU affinity experiment");
        }
        for version in [6, 10] {
            let err = bench_cpu_affinity::validate_format_version(version)
                .expect_err("unsupported format version must be rejected");
            assert!(
                err.to_string().contains("V7/V8/V9"),
                "unexpected error message: {err}"
            );
        }
    }

    #[test]
    fn offered_rate_ops_per_sec_requires_positive_rate_and_wal_concurrent() {
        let zero = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_concurrent",
                "--offered-rate-ops-per-sec",
                "0",
            ])
            .expect("parse zero offered rate"),
        );
        assert!(validate_config(&zero).is_err());

        let batch = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_batch_concurrent",
                "--offered-rate-ops-per-sec",
                "20000",
            ])
            .expect("parse batch offered rate"),
        );
        assert!(validate_run_mode(&batch, Some("wal_batch_concurrent")).is_err());

        let valid = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_concurrent",
                "--offered-rate-ops-per-sec",
                "20000",
            ])
            .expect("parse valid offered rate"),
        );
        assert!(validate_run_mode(&valid, Some("wal_concurrent")).is_ok());
    }

    #[test]
    fn wal_sync_diagnostics_require_bench_build_and_parallel_v7_or_v8_pitr() {
        let v8 = HarnessConfig::from_args(
            Args::try_parse_from(["write-perf", "--pitr", "--wal-sync-diagnostics"])
                .expect("parse V8 diagnostics option"),
        );
        let result = validate_config(&v8);
        if cfg!(feature = "bench") {
            result.expect("bench build can capture V8 sync diagnostics");
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let v7 = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-sync-diagnostics",
            ])
            .expect("parse V7 diagnostics option"),
        );
        let result = validate_config(&v7);
        if cfg!(feature = "bench") {
            result.expect("bench build can capture V7 sync diagnostics");
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let v7_leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-io-mode",
                "leader",
                "--wal-sync-diagnostics",
            ])
            .expect("parse V7 Leader diagnostics option"),
        );
        assert!(validate_config(&v7_leader).is_err());
        assert!(Args::try_parse_from(["write-perf", "--wal-sync-diagnostics"]).is_err());
    }

    #[cfg(feature = "bench")]
    #[test]
    fn wal_cpu_attribution_is_limited_to_point_wal_comparison() {
        let point = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_concurrent",
                "--pitr",
                "--wal-cpu-attribution-sample-every",
                "64",
            ])
            .expect("parse Point CPU attribution options"),
        );
        validate_config(&point).expect("valid V8 Point attribution options");
        validate_run_mode(&point, Some("wal_concurrent"))
            .expect("accept Point CPU attribution workload");
        validate_run_mode(&point, Some("wal_async_point"))
            .expect("accept Async Point CPU attribution workload");

        let v7 = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_async_point",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-cpu-attribution-sample-every",
                "64",
            ])
            .expect("parse V7 Point CPU attribution options"),
        );
        validate_config(&v7).expect("valid V7 Point attribution options");
        validate_run_mode(&v7, Some("wal_concurrent"))
            .expect("accept V7 Point CPU attribution on wal_concurrent");
        assert!(
            validate_run_mode(&v7, Some("wal_async_point"))
                .unwrap_err()
                .to_string()
                .contains("requires PITR V8")
        );

        let batch = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_batch_concurrent",
                "--pitr",
                "--wal-cpu-attribution-sample-every",
                "64",
            ])
            .expect("parse Batch CPU attribution options"),
        );
        assert!(
            validate_run_mode(&batch, Some("wal_batch_concurrent"))
                .unwrap_err()
                .to_string()
                .contains("requires --bench wal_concurrent or wal_async_point")
        );

        let no_workload = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-cpu-attribution-sample-every",
                "64",
            ])
            .expect("parse CPU attribution options without workload"),
        );
        assert!(
            validate_run_mode(&no_workload, None)
                .unwrap_err()
                .to_string()
                .contains("requires --bench wal_concurrent or wal_async_point")
        );
    }

    #[cfg(feature = "bench")]
    #[test]
    fn producer_stage_probe_cli_validation() {
        let valid = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_async_point",
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal-io-mode",
                "parallel",
                "--producer-stage-probe",
                "frame_finish_total",
                "--producer-stage-probe-sample-every",
                "64",
            ])
            .expect("parse producer stage probe options"),
        );
        validate_config(&valid).expect("valid producer stage probe config");
        validate_run_mode(&valid, Some("wal_async_point")).expect("valid async point run mode");
        validate_run_mode(&valid, Some("wal_concurrent")).expect("valid sync point run mode");
        assert!(
            validate_run_mode(&valid, Some("wal_batch_concurrent"))
                .unwrap_err()
                .to_string()
                .contains("requires --bench wal_concurrent or wal_async_point")
        );

        let async_only = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_async_point",
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal-io-mode",
                "parallel",
                "--producer-stage-probe",
                "mvcc_publish_commit_ts",
            ])
            .expect("parse mvcc_publish_commit_ts probe options"),
        );
        validate_config(&async_only).expect("valid mvcc_publish_commit_ts config");
        validate_run_mode(&async_only, Some("wal_async_point"))
            .expect("valid async point run mode");
        assert!(
            validate_run_mode(&async_only, Some("wal_concurrent"))
                .unwrap_err()
                .to_string()
                .contains("mvcc_publish_commit_ts requires --bench wal_async_point")
        );

        let unknown = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_async_point",
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal-io-mode",
                "parallel",
                "--producer-stage-probe",
                "nonexistent_stage",
            ])
            .expect("parse unknown stage"),
        );
        assert!(
            validate_config(&unknown)
                .unwrap_err()
                .to_string()
                .contains("unknown --producer-stage-probe")
        );

        let zero_every = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_async_point",
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal-io-mode",
                "parallel",
                "--producer-stage-probe",
                "memtable_skiplist_insert",
                "--producer-stage-probe-sample-every",
                "0",
            ])
            .expect("parse zero sample interval"),
        );
        assert!(
            validate_config(&zero_every)
                .unwrap_err()
                .to_string()
                .contains("must be greater than zero")
        );

        let v7 = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--bench",
                "wal_async_point",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-io-mode",
                "parallel",
                "--producer-stage-probe",
                "memtable_skiplist_insert",
            ])
            .expect("parse v7 stage probe"),
        );
        assert!(
            validate_config(&v7)
                .unwrap_err()
                .to_string()
                .contains("requires PITR V8 Parallel I/O")
        );
    }

    #[test]
    fn wal_hol_diagnostics_require_bench_build_and_v8_parallel() {
        let parallel = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "parallel",
                "--wal-hol-diagnostics",
            ])
            .expect("parse V8 HOL diagnostics option"),
        );
        let result = validate_config(&parallel);
        if cfg!(feature = "bench") {
            result.expect("bench build can capture V8 parallel HOL diagnostics");
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "leader",
                "--wal-hol-diagnostics",
            ])
            .expect("parse incompatible Leader diagnostics option"),
        );
        let leader_error = validate_config(&leader).unwrap_err().to_string();
        let expected_leader_error = if cfg!(feature = "bench") {
            "requires PITR V8 Parallel I/O"
        } else {
            "requires a bench build"
        };
        assert!(
            leader_error.contains(expected_leader_error),
            "{leader_error}"
        );
        assert!(Args::try_parse_from(["write-perf", "--wal-hol-diagnostics"]).is_err());
    }

    #[test]
    fn wal_durability_cycle_trace_requires_bench_build_and_v8_parallel() {
        let parallel = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "parallel",
                "--wal-durability-cycle-trace",
            ])
            .expect("parse V8 durability cycle trace option"),
        );
        let result = validate_config(&parallel);
        if cfg!(feature = "bench") {
            result.expect("bench build can capture V8 durability cycle trace");
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let v7 = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-io-mode",
                "parallel",
                "--wal-durability-cycle-trace",
            ])
            .expect("parse V7 durability cycle trace option"),
        );
        let v7_error = validate_config(&v7).unwrap_err().to_string();
        let expected_v7_error = if cfg!(feature = "bench") {
            "requires PITR V8 Parallel I/O"
        } else {
            "requires a bench build"
        };
        assert!(v7_error.contains(expected_v7_error), "{v7_error}");

        let leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "leader",
                "--wal-durability-cycle-trace",
            ])
            .expect("parse Leader durability cycle trace option"),
        );
        let leader_error = validate_config(&leader).unwrap_err().to_string();
        assert!(leader_error.contains(expected_v7_error), "{leader_error}");

        let zero_sample = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "parallel",
                "--wal-durability-cycle-trace",
                "--wal-durability-cycle-client-sample-every",
                "0",
            ])
            .expect("parse zero client sample cadence"),
        );
        let zero_sample_error = validate_config(&zero_sample).unwrap_err().to_string();
        let expected_zero_sample_error = if cfg!(feature = "bench") {
            "must be greater than zero"
        } else {
            "requires a bench build"
        };
        assert!(
            zero_sample_error.contains(expected_zero_sample_error),
            "{zero_sample_error}"
        );
        assert!(Args::try_parse_from(["write-perf", "--wal-durability-cycle-trace"]).is_err());
    }

    #[test]
    fn wal_completion_timeline_requires_bench_build_and_v7_or_v8_parallel() {
        let parallel = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "parallel",
                "--wal-completion-timeline",
            ])
            .expect("parse V8 completion timeline option"),
        );
        let result = validate_config(&parallel);
        if cfg!(feature = "bench") {
            result.expect("bench build can capture parallel completion timeline samples");
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let v7_parallel = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-io-mode",
                "parallel",
                "--wal-completion-timeline",
            ])
            .expect("parse V7 completion timeline option"),
        );
        let result = validate_config(&v7_parallel);
        if cfg!(feature = "bench") {
            result.expect("bench build can capture V7 completion handoff samples");
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "leader",
                "--wal-completion-timeline",
            ])
            .expect("parse incompatible Leader timeline option"),
        );
        let leader_error = validate_config(&leader).unwrap_err().to_string();
        let expected_leader_error = if cfg!(feature = "bench") {
            "requires PITR V7 or V8 Parallel I/O"
        } else {
            "requires a bench build"
        };
        assert!(
            leader_error.contains(expected_leader_error),
            "{leader_error}"
        );
        assert!(Args::try_parse_from(["write-perf", "--wal-completion-timeline"]).is_err());
    }

    #[test]
    fn wal_v8_durability_sampling_requires_bench_build_and_v8_parallel() {
        let parallel = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "parallel",
                "--wal-v8-durability-sample-every",
                "64",
            ])
            .expect("parse V8 durability sampling option"),
        );
        let result = validate_config(&parallel);
        if cfg!(feature = "bench") {
            result.expect("bench build can capture V8 durability phases");
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let zero_interval = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-v8-durability-sample-every",
                "0",
            ])
            .expect("parse zero sampling interval for validation"),
        );
        assert!(
            validate_config(&zero_interval)
                .unwrap_err()
                .to_string()
                .contains("greater than zero")
        );

        let leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "leader",
                "--wal-v8-durability-sample-every",
                "64",
            ])
            .expect("parse incompatible Leader sampling option"),
        );
        let leader_error = validate_config(&leader).unwrap_err().to_string();
        let expected_leader_error = if cfg!(feature = "bench") {
            "requires PITR V8 Parallel I/O"
        } else {
            "requires a bench build"
        };
        assert!(
            leader_error.contains(expected_leader_error),
            "{leader_error}"
        );
        assert!(
            Args::try_parse_from(["write-perf", "--wal-v8-durability-sample-every", "64"]).is_err()
        );
    }

    #[test]
    fn mutex_lock_sampling_requires_bench_build_and_versioned_parallel_wal() {
        let v8 = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "parallel",
                "--mutex-lock-sample-every",
                "64",
            ])
            .expect("parse V8 mutex sampling option"),
        );
        let v8_result = validate_config(&v8);
        if cfg!(feature = "bench") {
            v8_result.expect("bench build can capture V8 mutex diagnostics");
        } else {
            assert!(
                v8_result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let v7 = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-io-mode",
                "parallel",
                "--mutex-lock-sample-every",
                "64",
            ])
            .expect("parse V7 mutex sampling option"),
        );
        let v7_result = validate_config(&v7);
        if cfg!(feature = "bench") {
            v7_result.expect("bench build can capture V7 mutex diagnostics");
        } else {
            assert!(
                v7_result
                    .unwrap_err()
                    .to_string()
                    .contains("requires a bench build")
            );
        }

        let zero_interval = HarnessConfig::from_args(
            Args::try_parse_from(["write-perf", "--pitr", "--mutex-lock-sample-every", "0"])
                .expect("parse zero mutex sampling interval"),
        );
        assert!(
            validate_config(&zero_interval)
                .unwrap_err()
                .to_string()
                .contains("greater than zero")
        );

        let leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--wal-io-mode",
                "leader",
                "--mutex-lock-sample-every",
                "64",
            ])
            .expect("parse incompatible Leader mutex sampling option"),
        );
        let leader_error = validate_config(&leader).unwrap_err().to_string();
        let expected_leader_error = if cfg!(feature = "bench") {
            "requires PITR V7/V8 Parallel I/O"
        } else {
            "requires a bench build"
        };
        assert!(
            leader_error.contains(expected_leader_error),
            "{leader_error}"
        );
        assert!(Args::try_parse_from(["write-perf", "--mutex-lock-sample-every", "64"]).is_err());
    }

    #[test]
    fn commit_order_trace_requires_bench_linux_and_parallel_pitr() {
        let parallel = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal-io-mode",
                "parallel",
                "--commit-order-trace-limit",
                "128",
            ])
            .expect("parse commit-order trace option"),
        );
        let parallel_result = validate_config(&parallel);
        if cfg!(all(feature = "bench", target_os = "linux")) {
            parallel_result.expect("Linux bench build can trace parallel PITR writes");
        } else {
            let error = parallel_result.unwrap_err().to_string();
            let expected = if cfg!(feature = "bench") {
                "requires Linux"
            } else {
                "requires a bench build"
            };
            assert!(error.contains(expected), "{error}");
        }

        let leader = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal-io-mode",
                "leader",
                "--commit-order-trace-limit",
                "128",
            ])
            .expect("parse incompatible Leader trace option"),
        );
        let error = validate_config(&leader).unwrap_err().to_string();
        let expected = if !cfg!(feature = "bench") {
            "requires a bench build"
        } else if !cfg!(target_os = "linux") {
            "requires Linux"
        } else {
            "requires parallel WAL I/O"
        };
        assert!(error.contains(expected), "{error}");

        let zero_limit = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--pitr",
                "--pitr-format",
                "v7",
                "--wal-io-mode",
                "parallel",
                "--commit-order-trace-limit",
                "0",
            ])
            .expect("parse zero trace limit for validation"),
        );
        assert!(
            validate_config(&zero_limit)
                .unwrap_err()
                .to_string()
                .contains("between 1 and the bounded record cap")
        );
    }

    #[derive(Debug, Deserialize)]
    struct SchemaFixtureRecord {
        schema: String,
        workload: String,
        phase: Option<String>,
        task: Option<SchemaFixtureTask>,
        result: SchemaFixtureResult,
        validation: Option<SchemaFixtureValidation>,
    }

    #[derive(Debug, Deserialize)]
    struct SchemaFixtureTask {
        operation_mix: String,
        operation_mix_scheduler: String,
        key_selection: String,
        scramble_function: String,
        zipfian_exponent: Option<f64>,
        transaction_hot_set: Option<usize>,
        transaction_reads: Option<usize>,
        transaction_updates: Option<usize>,
        transaction_retries: Option<usize>,
        transaction_conflict_latency: Option<bool>,
    }

    #[derive(Debug, Deserialize)]
    struct SchemaFixtureResult {
        ops: Option<u64>,
        found: Option<u64>,
        total_nexts: Option<u64>,
    }

    #[derive(Debug, Deserialize)]
    struct SchemaFixtureValidation {
        read_hits: u64,
        read_misses: u64,
        completed_operations: u64,
    }

    struct SteadyStateSchemaFixtureCase {
        workload: &'static str,
        measurement: &'static str,
        key_selection: &'static str,
        operation_mix: &'static str,
        operation_mix_scheduler: &'static str,
        scramble_function: &'static str,
        zipfian_exponent: Option<f64>,
        result_found: Option<u64>,
        total_nexts: Option<u64>,
        read_hits: u64,
        read_misses: u64,
        completed_operations: u64,
    }

    fn parse_schema_fixture(json: serde_json::Value) -> SchemaFixtureRecord {
        serde_json::from_value(json).expect("parse schema fixture")
    }

    fn fixture_rate_window(total: u64) -> Option<RateWindowRecord> {
        if total == 0 {
            return None;
        }

        Some(RateWindowRecord {
            total,
            avg_per_sec: total as f64,
            p1_per_sec: total as f64,
            p50_per_sec: total as f64,
            p95_per_sec: total as f64,
            p99_per_sec: total as f64,
            min_per_sec: total as f64,
            max_per_sec: total as f64,
        })
    }

    fn steady_state_schema_fixture(case: SteadyStateSchemaFixtureCase) -> serde_json::Value {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let clients = if case.workload == "idle" { 0 } else { 4 };
        let operation_mix_period = match case.workload {
            "idle"
            | "point_read_missing_in_range"
            | "point_read_uniform"
            | "point_read_zipfian"
            | "range_scan_uniform"
            | "transaction_contention" => 1,
            _ => 1000,
        };
        let transaction_hot_set = (case.workload == "transaction_contention").then_some(128);
        let transaction_reads = (case.workload == "transaction_contention").then_some(5);
        let transaction_updates = (case.workload == "transaction_contention").then_some(5);
        let transaction_retries = (case.workload == "transaction_contention").then_some(0);
        let transaction_conflict_latency =
            (case.workload == "transaction_contention").then_some(true);
        let transaction_attempts = if case.workload == "transaction_contention" {
            case.completed_operations
        } else {
            0
        };
        let transaction_commits = if case.workload == "transaction_contention" {
            case.completed_operations
        } else {
            0
        };
        let expected_read_hits = match case.workload {
            "range_scan_uniform" | "sustained_ingest" => None,
            _ => Some(case.read_hits),
        };
        let expected_read_misses = match case.workload {
            "range_scan_uniform" | "sustained_ingest" => None,
            _ => Some(case.read_misses),
        };
        let complete_period_operations =
            case.completed_operations / operation_mix_period as u64 * operation_mix_period as u64;
        let tail_operations = case.completed_operations - complete_period_operations;
        let (tail_gets, tail_puts) = match case.workload {
            "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian" => {
                let mix = SteadyStateOperationMix::parse(case.operation_mix, operation_mix_period)
                    .expect("fixture operation mix should parse");
                let complete_periods = complete_period_operations / operation_mix_period as u64;
                let complete_gets = complete_periods * mix.get_slots as u64;
                let complete_puts = complete_periods * mix.put_slots as u64;
                let tail_gets = case.read_hits - complete_gets;
                let tail_puts = case.completed_operations - case.read_hits - complete_puts;
                assert_eq!(
                    tail_gets + tail_puts,
                    tail_operations,
                    "fixture mixed tail counters must reconcile"
                );
                (tail_gets, tail_operations - tail_gets)
            }
            "sustained_ingest" => (0, tail_operations),
            workload if workload.contains("point_read") => (tail_operations, 0),
            _ => (0, 0),
        };
        let mut measurement = make_measurement(
            &cfg,
            case.workload,
            case.measurement,
            &options,
            MeasurementParams {
                num: Some(1000),
                value_size: Some(400),
                seed: Some(42),
                rng_algorithm: Some("ChaCha12Rng"),
                seed_derivation: Some(STEADY_STATE_SEED_VERSION),
                key_selection: Some(case.key_selection),
                clients: Some(clients),
                warmup_secs: Some(0),
                measurement_secs: Some(1),
                operation_mix: Some(case.operation_mix.to_string()),
                operation_mix_period: Some(operation_mix_period),
                scan_limit: Some(10),
                latency_sample_every: Some(1000),
                transaction_hot_set,
                transaction_reads,
                transaction_updates,
                transaction_retries,
                ..MeasurementParams::default()
            },
            MeasurementResult {
                measure_elapsed_ms: 1000.0,
                ops: Some(case.completed_operations),
                ops_per_sec: Some(case.completed_operations as f64),
                entries: case.total_nexts,
                entries_per_sec: case.total_nexts.map(|nexts| nexts as f64),
                reads: Some(case.read_hits + case.read_misses),
                reads_per_sec: Some((case.read_hits + case.read_misses) as f64),
                found: case.result_found,
                total_nexts: case.total_nexts,
                ..MeasurementResult::default()
            },
            MeasurementCounters::default(),
        );
        if case.workload == "transaction_contention" {
            measurement.record.engine_options.serializable = true;
        }
        measurement.record.phase = Some("measurement");
        measurement.record.task = Some(SteadyStateTaskRecord {
            clients,
            warmup_secs: 0,
            measurement_secs: 1,
            operation_mix: case.operation_mix.to_string(),
            operation_mix_period,
            operation_mix_scheduler: case.operation_mix_scheduler,
            key_selection: case.key_selection,
            scan_limit: 10,
            seed: 42,
            rng_algorithm: "ChaCha12Rng",
            rng_crate_version: RAND_CHACHA_VERSION,
            seed_derivation: STEADY_STATE_SEED_VERSION,
            scramble_function: case.scramble_function,
            zipfian_exponent: case.zipfian_exponent,
            key_format: "be_u64_plus_ascii_zero_padding_20b",
            transaction_hot_set,
            transaction_reads,
            transaction_updates,
            transaction_retries,
            transaction_conflict_latency,
        });
        measurement.record.latency = Some(LatencyRecord {
            sample_every: 1000,
            samples: 1,
            unsampled_completed_operations: case.completed_operations.saturating_sub(1),
            avg_ms: Some(0.01),
            min_ms: Some(0.01),
            p50_ms: Some(0.01),
            p95_ms: Some(0.01),
            p99_ms: Some(0.01),
            p999_ms: Some(0.01),
            max_ms: Some(0.01),
        });
        let fixture_reads = match case.workload {
            "point_read_missing_in_range" | "point_read_uniform" | "point_read_zipfian" => {
                case.completed_operations
            }
            "range_scan_uniform" => case.completed_operations,
            "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian" => case.read_hits,
            "transaction_contention" => case.read_hits,
            _ => 0,
        };
        let fixture_writes = match case.workload {
            "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian" => {
                case.completed_operations - case.read_hits
            }
            "sustained_ingest" => case.completed_operations,
            "transaction_contention" => {
                case.completed_operations * transaction_updates.unwrap_or(0) as u64
            }
            _ => 0,
        };
        measurement.record.throughput = Some(ThroughputRecord {
            window_secs: 1,
            complete_windows: 1,
            operations: fixture_rate_window(case.completed_operations),
            reads: fixture_rate_window(fixture_reads),
            writes: fixture_rate_window(fixture_writes),
            logical_bytes: None,
            read_logical_bytes: None,
            write_logical_bytes: None,
            scan_rows: case.total_nexts.and_then(fixture_rate_window),
        });
        measurement.record.validation = Some(ValidationRecord {
            errors: 0,
            read_hits: case.read_hits,
            read_misses: case.read_misses,
            expected_read_hits,
            expected_read_misses,
            observed_operation_mix: case.operation_mix.to_string(),
            scan_count_errors: 0,
            scan_order_errors: 0,
            scan_key_errors: 0,
            transaction_attempts,
            transaction_commits,
            transaction_conflicts: 0,
            selected_operations: case.completed_operations,
            completed_operations: case.completed_operations,
            min_completed_operations: if case.workload == "idle" { 0 } else { 1 },
            complete_period_operations,
            tail_operations,
            tail_gets,
            tail_puts,
        });
        measurement.record.drain = Some(DrainRecord {
            flush_drain_ms: 0.0,
            background_drain_ms: None,
            background_drain_status: "not_requested",
        });
        measurement.record.counter_snapshots = Some(CounterSnapshotsRecord {
            before: MeasurementCounters::default(),
            after: MeasurementCounters::default(),
        });

        serde_json::to_value(&measurement.record).expect("serialize schema fixture")
    }

    fn steady_state_prepare_schema_fixture(dir: &Path) -> serde_json::Value {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let manifest = valid_golden_manifest(dir, &cfg, &options);
        let mut measurement = make_measurement(
            &cfg,
            "prepare_golden",
            "bulk_load",
            &options,
            MeasurementParams {
                num: Some(cfg.num),
                value_size: Some(cfg.value_size),
                seed: Some(cfg.seed),
                rng_algorithm: Some("none"),
                seed_derivation: None,
                key_selection: Some("ordered"),
                settle_timeout_secs: cfg.settle_timeout_secs,
                ..MeasurementParams::default()
            },
            MeasurementResult {
                load_elapsed_ms: Some(1.0),
                measure_elapsed_ms: 1.0,
                ops: Some(cfg.num as u64),
                ops_per_sec: Some(cfg.num as f64),
                writes: Some(cfg.num as u64),
                writes_per_sec: Some(cfg.num as f64),
                entries: Some(cfg.num as u64),
                entries_per_sec: Some(cfg.num as f64),
                ..MeasurementResult::default()
            },
            MeasurementCounters::default(),
        );
        measurement.record.phase = Some("prepare");
        measurement.record.golden_manifest = Some(manifest);
        measurement.record.drain = Some(DrainRecord {
            flush_drain_ms: 0.0,
            background_drain_ms: None,
            background_drain_status: "not_requested",
        });

        serde_json::to_value(&measurement.record).expect("serialize prepare fixture")
    }

    fn valid_golden_manifest(
        dir: &Path,
        cfg: &HarnessConfig,
        options: &LsmStorageOptions,
    ) -> GoldenManifestRecord {
        let engine_options = engine_options_record(options);
        let mut manifest = GoldenManifestRecord {
            manifest_schema: GOLDEN_MANIFEST_SCHEMA_V1.to_string(),
            manifest_path: golden_manifest_path(dir).display().to_string(),
            manifest_digest: String::new(),
            key_count: cfg.num,
            value_size: cfg.value_size,
            key_format: "be_u64_plus_ascii_zero_padding_20b".to_string(),
            engine_options_hash: stable_digest(
                &serde_json::to_vec(&engine_options).expect("serialize options"),
            ),
            engine_options,
            source_commit: source_commit(),
            sst_file_count: 1,
            vlog_file_count: 0,
            level_layout: "L0 (1): [0]\n".to_string(),
            settle_status: "settled".to_string(),
            settle_elapsed_ms: 0.0,
            settle_timeout_secs: None,
        };

        manifest.manifest_digest = golden_manifest_digest(&manifest).expect("digest manifest");

        manifest
    }

    #[test]
    fn parse_large_alias() {
        let args = Args::try_parse_from(["write-perf", "--large"]).expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        assert_eq!(cfg.preset_name, "large");
        assert_eq!(cfg.num, 2_000_000);
    }

    #[test]
    fn steady_state_defaults_follow_rfc_018() {
        let args =
            Args::try_parse_from(["write-perf", "--suite", "steady-state"]).expect("parse args");
        let cfg = HarnessConfig::from_args(args);

        assert_eq!(cfg.suite, Suite::SteadyState);
        assert_eq!(cfg.preset_name, "default");
        assert_eq!(cfg.num, 1_000_000);
        assert_eq!(cfg.value_size, 400);
        assert_eq!(cfg.clients, 16);
        assert_eq!(cfg.warmup_secs, 60);
        assert_eq!(cfg.measurement_secs, 180);
    }

    #[test]
    fn steady_state_smoke_defaults_follow_rfc_018() {
        let args =
            Args::try_parse_from(["write-perf", "--suite", "steady-state", "--preset", "smoke"])
                .expect("parse args");
        let cfg = HarnessConfig::from_args(args);

        assert_eq!(cfg.preset_name, "smoke");
        assert_eq!(cfg.num, 10_000);
        assert_eq!(cfg.value_size, 400);
        assert_eq!(cfg.clients, 1);
        assert_eq!(cfg.warmup_secs, 0);
        assert_eq!(cfg.measurement_secs, 1);
    }

    #[test]
    fn parse_golden_dataset_options() {
        let prepare_args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--prepare-golden",
            "--golden-path",
            "/tmp/toykv-golden",
        ])
        .expect("parse args");
        let prepare_cfg = HarnessConfig::from_args(prepare_args);

        assert!(prepare_cfg.prepare_golden);
        assert_eq!(
            prepare_cfg.golden_path,
            Some(PathBuf::from("/tmp/toykv-golden"))
        );
        assert!(!prepare_cfg.clone_golden);
        validate_config(&prepare_cfg).expect("prepare golden config");

        let clone_args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--golden-path",
            "/tmp/toykv-golden",
            "--clone-golden",
        ])
        .expect("parse args");
        let clone_cfg = HarnessConfig::from_args(clone_args);

        assert!(!clone_cfg.prepare_golden);
        assert_eq!(
            clone_cfg.golden_path,
            Some(PathBuf::from("/tmp/toykv-golden"))
        );
        assert!(clone_cfg.clone_golden);
        validate_config(&clone_cfg).expect("clone golden config");
    }

    #[test]
    fn prepare_golden_requires_golden_path() {
        let args =
            Args::try_parse_from(["write-perf", "--suite", "steady-state", "--prepare-golden"])
                .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("prepare without path should fail");

        assert!(err.to_string().contains("--prepare-golden requires"));
    }

    #[test]
    fn golden_options_require_steady_state_suite() {
        let args = Args::try_parse_from(["write-perf", "--golden-path", "/tmp/toykv-golden"])
            .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("legacy golden config should fail");

        assert!(err.to_string().contains("--suite steady-state"));
    }

    #[test]
    fn golden_path_requires_explicit_lifecycle() {
        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--golden-path",
            "/tmp/toykv-golden",
        ])
        .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("golden path without lifecycle should fail");

        assert!(
            err.to_string()
                .contains("--prepare-golden or --clone-golden")
        );
    }

    #[test]
    fn prepare_golden_rejects_clone_and_bench_filter() {
        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--prepare-golden",
            "--clone-golden",
            "--golden-path",
            "/tmp/toykv-golden",
        ])
        .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("prepare plus clone should fail");

        assert!(err.to_string().contains("cannot be combined"));

        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--prepare-golden",
            "--golden-path",
            "/tmp/toykv-golden",
            "--bench",
            "balanced",
        ])
        .expect("parse args");
        let bench_arg = args.bench.clone();
        let cfg = HarnessConfig::from_args(args);

        validate_config(&cfg).expect("prepare config");
        let err =
            validate_run_mode(&cfg, bench_arg.as_deref()).expect_err("prepare bench should fail");

        assert!(err.to_string().contains("does not support --bench"));
    }

    #[test]
    fn golden_clone_paths_reject_overlaps() {
        validate_golden_clone_paths(
            Path::new("/tmp/toykv-golden"),
            Path::new("/tmp/toykv-workload/point_read_uniform"),
        )
        .expect("separate paths");

        let err = validate_golden_clone_paths(
            Path::new("/tmp/toykv-golden"),
            Path::new("/tmp/toykv-golden"),
        )
        .expect_err("same path should fail");
        assert!(err.to_string().contains("must differ"));

        let err = validate_golden_clone_paths(
            Path::new("/tmp/toykv-golden"),
            Path::new("/tmp/toykv-golden/point_read_uniform"),
        )
        .expect_err("target inside source should fail");
        assert!(err.to_string().contains("must not be inside"));

        let err = validate_golden_clone_paths(
            Path::new("/tmp/toykv-workload/point_read_uniform/golden"),
            Path::new("/tmp/toykv-workload/point_read_uniform"),
        )
        .expect_err("source inside target should fail");
        assert!(err.to_string().contains("must not be inside workload path"));
    }

    #[cfg(unix)]
    #[test]
    fn golden_clone_paths_reject_symlink_overlaps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let golden = dir.path().join("golden");
        let link = dir.path().join("golden-link");
        fs::create_dir(&golden).expect("create golden");
        std::os::unix::fs::symlink(&golden, &link).expect("create symlink");

        let err = validate_golden_clone_paths(&link, &golden.join("point_read_uniform"))
            .expect_err("symlink target overlap should fail");

        assert!(err.to_string().contains("must not be inside"));
    }

    #[test]
    fn clone_golden_rejects_sustained_ingest_selection() {
        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--bench",
            "sustained_ingest",
            "--golden-path",
            "/tmp/toykv-golden",
            "--clone-golden",
        ])
        .expect("parse args");
        let bench_arg = args.bench.clone();
        let cfg = HarnessConfig::from_args(args);

        validate_config(&cfg).expect("clone config");
        validate_run_mode(&cfg, bench_arg.as_deref()).expect("run mode");
        let workloads = select_workloads(bench_arg.as_deref(), &cfg).expect("select workloads");
        let err = validate_selected_workloads(&cfg, &workloads)
            .expect_err("sustained ingest clone should fail");

        assert!(err.to_string().contains("sustained_ingest"));
    }

    #[test]
    fn clone_golden_rejects_transaction_contention_selection() {
        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--bench",
            "transaction_contention",
            "--golden-path",
            "/tmp/toykv-golden",
            "--clone-golden",
        ])
        .expect("parse args");
        let bench_arg = args.bench.clone();
        let cfg = HarnessConfig::from_args(args);

        validate_config(&cfg).expect("clone config");
        validate_run_mode(&cfg, bench_arg.as_deref()).expect("run mode");
        let workloads = select_workloads(bench_arg.as_deref(), &cfg).expect("select workloads");
        let err = validate_selected_workloads(&cfg, &workloads)
            .expect_err("transaction contention clone should fail");

        assert!(err.to_string().contains("transaction_contention"));
    }

    #[test]
    fn prepare_golden_uses_checkpoint_and_clone_preserves_golden() {
        let dir = tempfile::tempdir().expect("tempdir");
        let golden = dir.path().join("golden");
        let base = dir.path().join("workloads");
        let golden_arg = golden.to_string_lossy().into_owned();
        let base_arg = base.to_string_lossy().into_owned();

        let prepare_args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--preset",
            "smoke",
            "--num",
            "4",
            "--value-size",
            "8",
            "--no-wal",
            "--prepare-golden",
            "--golden-path",
            golden_arg.as_str(),
            "--path",
            base_arg.as_str(),
        ])
        .expect("parse prepare args");
        let prepare_cfg = HarnessConfig::from_args(prepare_args);
        validate_config(&prepare_cfg).expect("prepare config");
        prepare_steady_state_golden(&prepare_cfg).expect("prepare golden");
        assert!(golden.join("CHECKPOINT").exists());
        assert!(!checkpoint_target_lock_path(&golden).exists());
        let golden_manifest_before =
            fs::read_to_string(golden_manifest_path(&golden)).expect("read golden manifest");

        let clone_args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--preset",
            "smoke",
            "--num",
            "4",
            "--value-size",
            "8",
            "--no-wal",
            "--clone-golden",
            "--golden-path",
            golden_arg.as_str(),
            "--path",
            base_arg.as_str(),
        ])
        .expect("parse clone args");
        let clone_cfg = HarnessConfig::from_args(clone_args);
        validate_config(&clone_cfg).expect("clone config");

        let opened = open_loaded_steady_state_keyspace(&clone_cfg, "point_read_uniform")
            .expect("open cloned golden");

        assert!(opened.path.join("CHECKPOINT").exists());
        assert_eq!(
            opened
                .engine
                .get(&steady_state_loaded_key(0))
                .expect("get cloned key")
                .as_deref(),
            Some(vec![b'x'; 8].as_slice())
        );
        opened.engine.close().expect("close cloned engine");
        finalize_path(&clone_cfg, &opened.path).expect("cleanup clone");
        assert!(!checkpoint_target_lock_path(&opened.path).exists());
        assert_eq!(
            fs::read_to_string(golden_manifest_path(&golden)).expect("read golden manifest"),
            golden_manifest_before
        );
    }

    #[test]
    fn golden_manifest_validation_rejects_incompatible_value_size() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.value_size += 1;
        manifest.manifest_digest = golden_manifest_digest(&manifest).expect("digest manifest");
        write_golden_manifest(dir.path(), manifest).expect("write manifest");

        let err = read_and_validate_golden_manifest(&cfg, dir.path(), &options)
            .expect_err("incompatible value size should fail");

        assert!(err.to_string().contains("value_size"));
    }

    #[test]
    fn golden_manifest_validation_rejects_stale_source_commit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.source_commit = "stale-commit".to_string();
        manifest.manifest_digest = golden_manifest_digest(&manifest).expect("digest manifest");
        write_golden_manifest(dir.path(), manifest).expect("write manifest");

        let err = read_and_validate_golden_manifest(&cfg, dir.path(), &options)
            .expect_err("stale manifest should fail");

        assert!(
            err.to_string()
                .contains("does not match current source_commit")
        );
    }

    #[test]
    fn golden_manifest_validation_rejects_unknown_source_commit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.source_commit = "unknown".to_string();
        manifest.manifest_digest = golden_manifest_digest(&manifest).expect("digest manifest");
        write_golden_manifest(dir.path(), manifest).expect("write manifest");

        let err = read_and_validate_golden_manifest(&cfg, dir.path(), &options)
            .expect_err("unknown source commit should fail");

        assert!(
            err.to_string()
                .contains("golden source_commit must be known")
        );
    }

    #[test]
    fn source_commit_uses_build_or_git_metadata() {
        assert_ne!(source_commit(), "unknown");
    }

    #[test]
    fn golden_manifest_validation_rejects_incompatible_schema() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.manifest_schema = "kv-engine.steady-state-golden.v0".to_string();
        manifest.manifest_digest = golden_manifest_digest(&manifest).expect("digest manifest");
        write_golden_manifest(dir.path(), manifest).expect("write manifest");

        let err = read_and_validate_golden_manifest(&cfg, dir.path(), &options)
            .expect_err("incompatible schema should fail");

        assert!(
            err.to_string()
                .contains("unsupported golden manifest schema")
        );
    }

    #[test]
    fn golden_manifest_validation_rejects_tampered_digest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.key_count += 1;
        write_golden_manifest(dir.path(), manifest).expect("write manifest");

        let err = read_and_validate_golden_manifest(&cfg, dir.path(), &options)
            .expect_err("tampered manifest should fail");

        assert!(err.to_string().contains("digest does not match"));
    }

    #[test]
    fn golden_manifest_validation_accepts_pre_serializable_v1_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.engine_options_hash =
            legacy_engine_options_hash(&manifest.engine_options).expect("legacy options hash");
        manifest.manifest_digest =
            legacy_golden_manifest_digest(&manifest).expect("legacy manifest digest");
        let mut json = serde_json::to_value(&manifest).expect("serialize manifest");
        json["engine_options"]
            .as_object_mut()
            .expect("engine options object")
            .remove("serializable");
        fs::write(
            golden_manifest_path(dir.path()),
            serde_json::to_vec_pretty(&json).expect("serialize legacy manifest"),
        )
        .expect("write manifest");

        let parsed = read_and_validate_golden_manifest(&cfg, dir.path(), &options)
            .expect("legacy v1 manifest should validate");

        assert!(!parsed.engine_options.serializable);
    }

    #[test]
    fn golden_manifest_validation_rejects_hybrid_legacy_digest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.manifest_digest =
            legacy_golden_manifest_digest(&manifest).expect("legacy manifest digest");
        let mut json = serde_json::to_value(&manifest).expect("serialize manifest");
        json["engine_options"]
            .as_object_mut()
            .expect("engine options object")
            .remove("serializable");
        fs::write(
            golden_manifest_path(dir.path()),
            serde_json::to_vec_pretty(&json).expect("serialize hybrid manifest"),
        )
        .expect("write manifest");

        let err = read_and_validate_golden_manifest(&cfg, dir.path(), &options)
            .expect_err("hybrid legacy manifest should fail");

        assert!(err.to_string().contains("digest does not match"));
    }

    #[test]
    fn explicit_no_wal_overrides_wal_default() {
        let args = Args::try_parse_from(["write-perf", "--suite", "steady-state", "--no-wal"])
            .expect("parse args");
        let cfg = HarnessConfig::from_args(args);

        assert!(!cfg.build_options(false, false).enable_wal);
        assert!(cfg.build_options(true, false).enable_wal);
    }

    #[test]
    fn steady_state_enables_wal_by_default() {
        let args =
            Args::try_parse_from(["write-perf", "--suite", "steady-state"]).expect("parse args");
        let cfg = HarnessConfig::from_args(args);

        assert!(cfg.build_options(false, false).enable_wal);
    }

    #[test]
    fn parse_subset_aliases() {
        let selected = select_workloads(Some("fillseq,readseq_validate_order"), &legacy_cfg())
            .expect("select workloads");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["fillseq", "readseq_validate_order"]);
    }

    #[test]
    fn parse_idle_workload() {
        let selected =
            select_workloads(Some("idle"), &steady_state_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["idle"]);
    }

    #[test]
    fn parse_wal_batch_alias() {
        let selected = select_workloads(Some("wal_batch"), &legacy_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["wal_batch_concurrent"]);
    }

    #[test]
    fn parse_wal_batch_delete_alias() {
        let selected =
            select_workloads(Some("wal_batch_delete"), &legacy_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["wal_batch_delete_concurrent"]);
    }

    #[test]
    fn parse_memtable_publish_alias() {
        let selected =
            select_workloads(Some("memtable_publish"), &legacy_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["memtable_publish_concurrent"]);
    }

    #[test]
    fn parse_memtable_publish_delete_alias() {
        let selected = select_workloads(Some("memtable_publish_delete"), &legacy_cfg())
            .expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["memtable_publish_delete_concurrent"]);
    }

    #[test]
    fn parse_crud_phase_batch_alias() {
        let selected =
            select_workloads(Some("crud_phase_batch"), &legacy_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["crud_phase_batch_writes"]);
    }

    #[test]
    fn parse_crud_batch_create_100_alias() {
        let selected = select_workloads(Some("crud_batch_create_100"), &legacy_cfg())
            .expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["crud_bench_batch_create_100"]);
    }

    #[test]
    fn ordered_integer_key_bytes_match_crud_bench() {
        assert_eq!(ordered_integer_key_bytes(0), 1u32.to_ne_bytes());
        assert_eq!(ordered_integer_key_bytes(99), 100u32.to_ne_bytes());
        assert_eq!(ordered_integer_key_bytes(100), 101u32.to_ne_bytes());
    }

    #[test]
    fn steady_state_missing_key_uses_reserved_padding_byte() {
        let loaded = steady_state_loaded_key(7);
        let missing = steady_state_missing_key(7);
        let next_loaded = steady_state_loaded_key(8);

        assert_eq!(loaded.len(), 20);
        assert_eq!(&loaded[..8], &7u64.to_be_bytes());
        assert!(loaded[8..].iter().all(|b| *b == b'0'));
        assert_eq!(&missing[..19], &loaded[..19]);
        assert_eq!(missing[19], b'1');
        assert!(loaded < missing);
        assert!(missing < next_loaded);
    }

    #[test]
    fn parse_point_read_missing_in_range_workload() {
        let selected = select_workloads(Some("readmissing_in_range"), &steady_state_cfg())
            .expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["point_read_missing_in_range"]);
    }

    #[test]
    fn parse_balanced_zipfian_workload() {
        let selected =
            select_workloads(Some("balanced"), &steady_state_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["balanced_zipfian"]);
    }

    #[test]
    fn parse_mixed_zipfian_workloads() {
        let selected =
            select_workloads(Some("readheavy,balanced,updateheavy"), &steady_state_cfg())
                .expect("select workloads");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(
            names,
            vec![
                "read_heavy_zipfian",
                "balanced_zipfian",
                "update_heavy_zipfian"
            ]
        );
    }

    #[test]
    fn parse_sustained_ingest_workload() {
        let selected =
            select_workloads(Some("ingest"), &steady_state_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["sustained_ingest"]);
    }

    #[test]
    fn parse_transaction_contention_workload() {
        let selected =
            select_workloads(Some("txn_contention"), &steady_state_cfg()).expect("select workload");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(names, vec!["transaction_contention"]);
    }

    #[test]
    fn parse_point_read_steady_state_workloads() {
        let selected = select_workloads(
            Some("readuniform,readzipfian,scanuniform"),
            &steady_state_cfg(),
        )
        .expect("select workloads");
        let names: Vec<_> = selected.iter().map(|w| w.name).collect();
        assert_eq!(
            names,
            vec![
                "point_read_uniform",
                "point_read_zipfian",
                "range_scan_uniform"
            ]
        );
    }

    #[test]
    fn balanced_zipfian_operation_mix_has_deterministic_period_counts() {
        let mix = SteadyStateOperationMix::parse("get=0.5,put=0.5", 1000).expect("parse mix");
        let schedule = mix.shuffled_schedule(42, 0);
        let gets = schedule
            .iter()
            .filter(|operation| matches!(operation, SteadyStateOperation::Get))
            .count();
        let puts = schedule
            .iter()
            .filter(|operation| matches!(operation, SteadyStateOperation::Put))
            .count();

        assert_eq!(schedule.len(), 1000);
        assert_eq!(gets, 500);
        assert_eq!(puts, 500);
    }

    #[test]
    fn mixed_zipfian_operation_mixes_have_deterministic_period_counts() {
        let read_heavy =
            SteadyStateOperationMix::parse("get=0.95,put=0.05", 1000).expect("parse mix");
        assert_eq!(read_heavy.get_slots, 950);
        assert_eq!(read_heavy.put_slots, 50);

        let update_heavy =
            SteadyStateOperationMix::parse("get=0.05,put=0.95", 1000).expect("parse mix");
        assert_eq!(update_heavy.get_slots, 50);
        assert_eq!(update_heavy.put_slots, 950);
    }

    #[test]
    fn balanced_zipfian_rejects_unsupported_mix_operation() {
        let err = SteadyStateOperationMix::parse("get=0.5,delete=0.5", 1000)
            .expect_err("unsupported operation should fail");
        assert!(err.to_string().contains("support only get and put"));
    }

    #[test]
    fn zipfian_sampler_stays_inside_keyspace() {
        let sampler = ZipfianSampler::new(17, STEADY_STATE_ZIPFIAN_EXPONENT).expect("sampler");
        let mut rng = ChaCha12Rng::seed_from_u64(steady_state_stream_seed(
            42,
            STEADY_STATE_KEY_STREAM_LABEL,
            0,
        ));

        for _ in 0..1000 {
            assert!(sampler.sample(&mut rng) < 17);
        }
    }

    #[test]
    fn steady_state_window_phase_separates_streams() {
        let warmup_seed =
            steady_state_stream_seed(42, SteadyStateWindowPhase::Warmup.stream_label(), 0);
        let measurement_seed =
            steady_state_stream_seed(42, SteadyStateWindowPhase::Measurement.stream_label(), 0);

        assert_ne!(warmup_seed, measurement_seed);
        assert_ne!(
            steady_state_stream_seed(warmup_seed, STEADY_STATE_KEY_STREAM_LABEL, 0),
            steady_state_stream_seed(measurement_seed, STEADY_STATE_KEY_STREAM_LABEL, 0)
        );
    }

    #[test]
    fn rand_chacha_version_matches_lockfile() {
        let package = include_str!("../../../Cargo.lock")
            .split("[[package]]")
            .find(|package| package.contains("name = \"rand_chacha\""))
            .expect("rand_chacha package in Cargo.lock");

        assert!(
            package.contains(&format!("version = \"{RAND_CHACHA_VERSION}\"")),
            "update RAND_CHACHA_VERSION when Cargo.lock changes rand_chacha"
        );
    }

    #[test]
    fn default_legacy_selection_excludes_steady_state_workloads() {
        let selected = select_workloads(None, &legacy_cfg()).expect("select workloads");
        assert!(
            selected
                .iter()
                .all(|workload| workload.suite == Suite::Legacy)
        );
        assert!(
            !selected
                .iter()
                .any(|workload| workload.name == "point_read_missing_in_range")
        );
    }

    #[test]
    fn default_clone_golden_selection_excludes_mutating_steady_state_workloads() {
        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--golden-path",
            "/tmp/toykv-golden",
            "--clone-golden",
        ])
        .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let selected = select_workloads(None, &cfg).expect("select workloads");
        let names: Vec<_> = selected.iter().map(|workload| workload.name).collect();

        assert!(!names.is_empty());
        assert!(names.contains(&"point_read_uniform"));
        assert!(names.contains(&"balanced_zipfian"));
        assert!(!names.contains(&"sustained_ingest"));
        assert!(!names.contains(&"transaction_contention"));
    }

    #[test]
    fn steady_state_workload_requires_steady_state_suite() {
        let err = select_workloads(Some("point_read_missing_in_range"), &legacy_cfg())
            .expect_err("wrong suite should fail");
        assert!(err.to_string().contains("belongs to"));
    }

    #[test]
    fn wal_required_workload_rejects_no_wal() {
        let args =
            Args::try_parse_from(["write-perf", "--bench", "wal", "--no-wal"]).expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = select_workloads(Some("wal"), &cfg).expect_err("wal workload should fail");
        assert!(err.to_string().contains("requires WAL"));
    }

    #[test]
    fn default_no_wal_selection_skips_wal_required_workloads() {
        let args = Args::try_parse_from(["write-perf", "--no-wal"]).expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let selected = select_workloads(None, &cfg).expect("select workloads");

        assert!(!selected.is_empty());
        assert!(selected.iter().all(|workload| !workload.requires_wal));
    }

    #[test]
    fn parse_wal_batch_size() {
        let args =
            Args::try_parse_from(["write-perf", "--wal-batch-size", "100"]).expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        assert_eq!(cfg.wal_batch_size, 100);
    }

    #[test]
    fn effective_wal_batch_size_uses_largest_writer_partition() {
        assert_eq!(effective_wal_batch_size(100, 4, 100), 25);
        assert_eq!(effective_wal_batch_size(101, 4, 100), 26);
        assert_eq!(effective_wal_batch_size(1000, 4, 100), 100);
    }

    #[test]
    fn effective_wal_batch_commit_count_sums_each_writer_partition() {
        assert_eq!(effective_wal_batch_commit_count(29, 4, 4), 8);
        assert_eq!(effective_wal_batch_commit_count(10, 4, 3), 4);
    }

    #[test]
    fn reject_unsupported_readreverse_selector() {
        let err = select_workloads(Some("readreverse"), &legacy_cfg())
            .expect_err("readreverse should fail");
        assert!(err.to_string().contains("unsupported"));
    }

    #[test]
    fn json_record_contains_measurement_name() {
        let cfg = HarnessConfig {
            suite: Suite::Legacy,
            preset_name: "default",
            run_id: "1".to_string(),
            base_path: PathBuf::from("/tmp/write-perf"),
            cleanup: true,
            output: OutputFormat::Json,
            pitr: false,
            pitr_format: None,
            pitr_max_segment_bytes: None,
            pitr_max_unarchived_bytes: None,
            timed_steady: false,
            num: 1,
            reads: 1,
            duration_secs: 1,
            scan_num: 1,
            value_size: 1,
            threads: 1,
            tokio_threads: 4,
            readers: 1,
            seeks: 1,
            seek_nexts: 1,
            seed: 1,
            cache_capacity: 1,
            target_sst_size: 1,
            memtable_limit: 1,
            parallel_scan_max_parallelism: 1,
            parallel_scan_batch_rows: 1,
            parallel_scan_batch_bytes: 1,
            parallel_scan_yield_every_rows: 1,
            parallel_scan_channel_capacity: 1,
            wal_batch_size: 1,
            mixed_batch_threads: None,
            parallel_scan_cache_admission: "bypass".to_string(),
            compaction: CompactionMode::None,
            wal_override: None,
            wal_io_mode: WalIoModeArg::Leader,
            wal_io_mode_explicit: false,
            expected_v8_data_backend: None,
            wal_sync_diagnostics: false,
            wal_durability_cycle_trace: false,
            wal_durability_cycle_client_sample_every: 16,
            wal_hol_diagnostics: false,
            wal_completion_timeline: false,
            wal_completion_timeline_sample_every: None,
            wal_v8_durability_sample_every: None,
            wal_cpu_attribution_sample_every: None,
            producer_stage_probe: None,
            producer_stage_probe_sample_every: None,
            mutex_lock_sample_every: None,
            alloc_sample_every: None,
            mvcc_publication_sample_every: None,
            commit_order_trace_limit: None,
            vlog_override: false,
            profile: true,
            clients: 1,
            warmup_secs: 0,
            measurement_secs: 1,
            operation_mix: None,
            operation_mix_period: 1000,
            scan_limit: 1,
            latency_sample_every: None,
            offered_rate_ops_per_sec: None,
            settle_timeout_secs: None,
            transaction_hot_set: 1,
            transaction_reads: 1,
            transaction_updates: 1,
            transaction_retries: 0,
            prepare_golden: false,
            golden_path: None,
            clone_golden: false,
            num_overridden: false,
            value_size_overridden: false,
        };
        let options = cfg.build_options(false, false);
        let measurement = make_measurement(
            &cfg,
            "wal_concurrent",
            "concurrent",
            &options,
            MeasurementParams {
                wal_format_version: Some(7),
                wal_io_mode: Some("parallel"),
                wal_runtime_counters_available: Some(cfg!(feature = "bench")),
                ..MeasurementParams::default()
            },
            MeasurementResult {
                measure_elapsed_ms: 1.0,
                wal_pipeline: cfg!(feature = "bench").then(|| WalPipelineRecord {
                    frontier_writes: 2,
                    frontier_bytes: 8192,
                    frontier_write_ns: 4500,
                    v8_data_write_call_ns: 0,
                    sync_coalesce_wait_calls: 3,
                    sync_coalesce_wait_ns: 9000,
                    wal_io_start: cfg!(feature = "bench").then_some(WalIoDiagnosticsRecord {
                        data: WalIoHandleRecord {
                            o_direct: Some(true),
                            device: 7,
                            inode: 11,
                        },
                        frontier: WalIoHandleRecord {
                            o_direct: Some(false),
                            device: 7,
                            inode: 11,
                        },
                        sync: WalIoHandleRecord {
                            o_direct: Some(false),
                            device: 7,
                            inode: 11,
                        },
                        extent_preparation: None,
                        sliding_extent_preparation: None,
                        progress_ring_enabled: false,
                        progress_cursor_enabled: false,
                        cursor_direct_completion_enabled: false,
                        cursor_direct_completion_select_wake_enabled: false,
                        coalesce_ready_target: Some(8),
                        coalesce_ready_target_hits: 0,
                        coalesce_target_policy: "always".to_string(),
                        coalesce_target_eligible_cycles: 0,
                        coalesce_target_mixed_fallback_cycles: 0,
                        coalesce_target_initial_hits: 0,
                        coalesce_target_after_wake_hits: 0,
                        cursor_singleton_submission_enabled: false,
                        admission_cursor_publish_fast_path_enabled: false,
                        point_buffer_preallocation_enabled: false,
                        independent_ack_waiter_enabled: false,
                        dedicated_durability_driver_enabled: false,
                        worker_durability_enabled: false,
                        worker_coalesce_mode: "dynamic".to_string(),
                        worker_coordinator_retry_us: 200,
                        worker_coordinator_retry_mode: "timer".to_string(),
                        worker_durability_state_mode: "coordinator".to_string(),
                        worker_fsync_mode: "io_uring".to_string(),
                        worker_fsync_sqe_count: 0,
                        worker_linked_fsync_sqe_count: 0,
                        worker_data_buffers_completed: 0,
                        worker_data_sqes_submitted: 0,
                        worker_data_cqes_completed: 0,
                        worker_data_dsync_cqe_count: 0,
                        worker_frontier_dsync_cqe_count: 0,
                        worker_durability_completion_count: 0,
                        worker_data_writev_max_iovecs: 1,
                        worker_data_writev_coalesce_target: 0,
                        worker_data_writev_coalesce_max_wait_us: 0,
                        worker_data_writev_sqe_count: 0,
                        worker_data_writev_buffers_coalesced: 0,
                        #[cfg(feature = "bench")]
                        worker_arrival: Default::default(),
                        worker_writev_len_hist: [0; 17],
                        worker_ready_frames_at_submit_sum: 0,
                        worker_ready_frames_at_submit_max: 0,
                        worker_contiguous_ready_frames_sum: 0,
                        worker_contiguous_ready_frames_max: 0,
                        worker_admitted_not_ready_tickets_sum: 0,
                        worker_admitted_not_ready_tickets_max: 0,
                        worker_admitted_not_ready_nonzero_submits: 0,
                        worker_submit_reason_max_iovecs: 0,
                        worker_submit_reason_queue_empty: 0,
                        worker_submit_reason_offset_gap: 0,
                        worker_submit_reason_max_bytes: 0,
                        worker_submit_reason_poisoned: 0,
                        worker_submit_reason_writev_disabled: 0,
                        worker_data_sqe_inflight_at_submit_sum: 0,
                        worker_data_sqe_inflight_at_submit_max: 0,
                        worker_data_sqe_inflight_zero_submits: 0,
                        worker_writev_joint_defer_eligible_lt4_submits: 0,
                        worker_writev_joint_defer_eligible_lt8_submits: 0,
                        worker_writev_coalesce_decision_eligible_polls: 0,
                        worker_writev_coalesce_defer_starts: 0,
                        worker_writev_coalesce_release_target_met: 0,
                        worker_writev_coalesce_release_deadline_expired: 0,
                        worker_writev_coalesce_release_inflight_zero: 0,
                        worker_writev_coalesce_release_no_admitted: 0,
                        worker_writev_coalesce_release_flush_or_stop: 0,
                        worker_writev_coalesce_wait_ns: 0,
                        worker_durability_ready_drain_cap_hits: 0,
                        worker_durability_ready_data_groups_drained: 0,
                        worker_durability_ready_data_groups_deferred: 0,
                        worker_packed_data_frames: 0,
                        worker_packed_tickets: 0,
                        worker_solo_deferred_data_frames: 0,
                        worker_deferred_hol_blocked_polls: 0,
                        worker_deferred_hol_blocked_wall_ns: 0,
                        worker_deferred_extent_pending_stalls: 0,
                        worker_deferred_extent_pending_wait_ns: 0,
                        worker_deferred_extent_pending_fast_skips: 0,
                        worker_deferred_allocator_busy_retries: 0,
                        #[cfg(feature = "bench")]
                        worker_cpu: None,
                        worker_deferred_placement_cpu_ns: 0,
                        worker_deferred_stamp_cpu_ns: 0,
                        worker_packed_encode_cpu_ns: 0,
                        worker_v8_header_flags: 0,
                        worker_critical_path_enabled: false,
                        #[cfg(feature = "bench")]
                        worker_critical_path_snapshot: None,
                        dedicated_durability_diagnostics_enabled: false,
                        dedicated_durability_requests: 0,
                        dedicated_durability_wake_signals: 0,
                        dedicated_durability_coalesced_wakes: 0,
                        dedicated_durability_advance_attempts: 0,
                        caller_durability_driver_election_attempts: 0,
                        point_buffer_preallocation_attempts: 0,
                        point_buffer_preallocation_hits: 0,
                        point_buffer_preallocation_fallbacks: 0,
                        point_resource_retirement_mode: 0,
                        point_resource_retirement_detached_prefixes: 0,
                        point_resource_retirement_detached_tickets: 0,
                        point_resource_retirement_batched_prefixes: 0,
                        point_resource_preclaim_enabled: false,
                        point_resource_preclaim_sum_cache_enabled: false,
                        point_resource_preclaim_after_buffer_enabled: false,
                        point_resource_preclaim_attempts: 0,
                        point_resource_preclaim_granted: 0,
                        point_resource_preclaim_promoted: 0,
                        point_resource_preclaim_invalidated: 0,
                        point_resource_preclaim_owner_trylock_busy: 0,
                        point_resource_preclaim_owner_retired: 0,
                        point_resource_preclaim_ledger_trylock_busy: 0,
                        point_resource_preclaim_max_preclaims: 0,
                        point_resource_preclaim_max_live: 0,
                        point_resource_preclaim_logical_quota_rejected: 0,
                        point_resource_preclaim_source_spool_quota_rejected: 0,
                        point_resource_preclaim_buffer_quota_rejected: 0,
                        point_resource_preclaim_seal_index_quota_rejected: 0,
                        point_resource_preclaim_recovery_workspace_rejected: 0,
                        point_resource_preclaim_arithmetic_rejected: 0,
                        point_resource_preclaim_invalid_charge_rejected: 0,
                        point_resource_preclaim_fallbacks: 0,
                        point_resource_preclaim_revoked: 0,
                        point_resource_preclaim_abandoned: 0,
                        point_resource_preclaim_cpu_sample_every: 0,
                        point_resource_preclaim_cpu_ns: 0,
                        point_resource_preclaim_cpu_samples: 0,
                        point_resource_preclaim_promotion_cpu_ns: 0,
                        point_resource_preclaim_promotion_cpu_samples: 0,
                        max_inflight_tickets: 32,
                        ticket_window_full_wait_requests: 0,
                        ticket_window_full_wait_count: 0,
                        ticket_window_full_wait_ns: 0,
                        max_inflight_tickets_observed: 0,
                        #[cfg(feature = "bench")]
                        progress_diagnostics: None,
                    }),
                    wal_io_end: cfg!(feature = "bench").then_some(WalIoDiagnosticsRecord {
                        data: WalIoHandleRecord {
                            o_direct: Some(true),
                            device: 7,
                            inode: 11,
                        },
                        frontier: WalIoHandleRecord {
                            o_direct: Some(false),
                            device: 7,
                            inode: 11,
                        },
                        sync: WalIoHandleRecord {
                            o_direct: Some(false),
                            device: 7,
                            inode: 11,
                        },
                        extent_preparation: None,
                        sliding_extent_preparation: None,
                        progress_ring_enabled: false,
                        progress_cursor_enabled: false,
                        cursor_direct_completion_enabled: false,
                        cursor_direct_completion_select_wake_enabled: false,
                        coalesce_ready_target: Some(8),
                        coalesce_ready_target_hits: 2,
                        coalesce_target_policy: "always".to_string(),
                        coalesce_target_eligible_cycles: 2,
                        coalesce_target_mixed_fallback_cycles: 0,
                        coalesce_target_initial_hits: 1,
                        coalesce_target_after_wake_hits: 1,
                        cursor_singleton_submission_enabled: false,
                        admission_cursor_publish_fast_path_enabled: false,
                        point_buffer_preallocation_enabled: false,
                        independent_ack_waiter_enabled: false,
                        dedicated_durability_driver_enabled: false,
                        worker_durability_enabled: false,
                        worker_coalesce_mode: "dynamic".to_string(),
                        worker_coordinator_retry_us: 200,
                        worker_coordinator_retry_mode: "timer".to_string(),
                        worker_durability_state_mode: "coordinator".to_string(),
                        worker_fsync_mode: "io_uring".to_string(),
                        worker_fsync_sqe_count: 7,
                        worker_linked_fsync_sqe_count: 0,
                        worker_data_buffers_completed: 19,
                        worker_data_sqes_submitted: 13,
                        worker_data_cqes_completed: 13,
                        worker_data_dsync_cqe_count: 13,
                        worker_frontier_dsync_cqe_count: 5,
                        worker_durability_completion_count: 11,
                        worker_data_writev_max_iovecs: 1,
                        worker_data_writev_coalesce_target: 0,
                        worker_data_writev_coalesce_max_wait_us: 0,
                        worker_data_writev_sqe_count: 3,
                        worker_data_writev_buffers_coalesced: 9,
                        #[cfg(feature = "bench")]
                        worker_arrival: Default::default(),
                        worker_writev_len_hist: [0; 17],
                        worker_ready_frames_at_submit_sum: 0,
                        worker_ready_frames_at_submit_max: 0,
                        worker_contiguous_ready_frames_sum: 0,
                        worker_contiguous_ready_frames_max: 0,
                        worker_admitted_not_ready_tickets_sum: 0,
                        worker_admitted_not_ready_tickets_max: 0,
                        worker_admitted_not_ready_nonzero_submits: 0,
                        worker_submit_reason_max_iovecs: 0,
                        worker_submit_reason_queue_empty: 0,
                        worker_submit_reason_offset_gap: 0,
                        worker_submit_reason_max_bytes: 0,
                        worker_submit_reason_poisoned: 0,
                        worker_submit_reason_writev_disabled: 0,
                        worker_data_sqe_inflight_at_submit_sum: 0,
                        worker_data_sqe_inflight_at_submit_max: 0,
                        worker_data_sqe_inflight_zero_submits: 0,
                        worker_writev_joint_defer_eligible_lt4_submits: 0,
                        worker_writev_joint_defer_eligible_lt8_submits: 0,
                        worker_writev_coalesce_decision_eligible_polls: 0,
                        worker_writev_coalesce_defer_starts: 0,
                        worker_writev_coalesce_release_target_met: 0,
                        worker_writev_coalesce_release_deadline_expired: 0,
                        worker_writev_coalesce_release_inflight_zero: 0,
                        worker_writev_coalesce_release_no_admitted: 0,
                        worker_writev_coalesce_release_flush_or_stop: 0,
                        worker_writev_coalesce_wait_ns: 0,
                        worker_durability_ready_drain_cap_hits: 0,
                        worker_durability_ready_data_groups_drained: 0,
                        worker_durability_ready_data_groups_deferred: 0,
                        worker_packed_data_frames: 0,
                        worker_packed_tickets: 0,
                        worker_solo_deferred_data_frames: 0,
                        worker_deferred_hol_blocked_polls: 0,
                        worker_deferred_hol_blocked_wall_ns: 0,
                        worker_deferred_extent_pending_stalls: 0,
                        worker_deferred_extent_pending_wait_ns: 0,
                        worker_deferred_extent_pending_fast_skips: 0,
                        worker_deferred_allocator_busy_retries: 0,
                        #[cfg(feature = "bench")]
                        worker_cpu: None,
                        worker_deferred_placement_cpu_ns: 0,
                        worker_deferred_stamp_cpu_ns: 0,
                        worker_packed_encode_cpu_ns: 0,
                        worker_v8_header_flags: 0,
                        worker_critical_path_enabled: false,
                        #[cfg(feature = "bench")]
                        worker_critical_path_snapshot: None,
                        dedicated_durability_diagnostics_enabled: false,
                        dedicated_durability_requests: 0,
                        dedicated_durability_wake_signals: 0,
                        dedicated_durability_coalesced_wakes: 0,
                        dedicated_durability_advance_attempts: 0,
                        caller_durability_driver_election_attempts: 0,
                        point_buffer_preallocation_attempts: 0,
                        point_buffer_preallocation_hits: 0,
                        point_buffer_preallocation_fallbacks: 0,
                        point_resource_retirement_mode: 0,
                        point_resource_retirement_detached_prefixes: 0,
                        point_resource_retirement_detached_tickets: 0,
                        point_resource_retirement_batched_prefixes: 0,
                        point_resource_preclaim_enabled: false,
                        point_resource_preclaim_sum_cache_enabled: false,
                        point_resource_preclaim_after_buffer_enabled: false,
                        point_resource_preclaim_attempts: 0,
                        point_resource_preclaim_granted: 0,
                        point_resource_preclaim_promoted: 0,
                        point_resource_preclaim_invalidated: 0,
                        point_resource_preclaim_owner_trylock_busy: 0,
                        point_resource_preclaim_owner_retired: 0,
                        point_resource_preclaim_ledger_trylock_busy: 0,
                        point_resource_preclaim_max_preclaims: 0,
                        point_resource_preclaim_max_live: 0,
                        point_resource_preclaim_logical_quota_rejected: 0,
                        point_resource_preclaim_source_spool_quota_rejected: 0,
                        point_resource_preclaim_buffer_quota_rejected: 0,
                        point_resource_preclaim_seal_index_quota_rejected: 0,
                        point_resource_preclaim_recovery_workspace_rejected: 0,
                        point_resource_preclaim_arithmetic_rejected: 0,
                        point_resource_preclaim_invalid_charge_rejected: 0,
                        point_resource_preclaim_fallbacks: 0,
                        point_resource_preclaim_revoked: 0,
                        point_resource_preclaim_abandoned: 0,
                        point_resource_preclaim_cpu_sample_every: 0,
                        point_resource_preclaim_cpu_ns: 0,
                        point_resource_preclaim_cpu_samples: 0,
                        point_resource_preclaim_promotion_cpu_ns: 0,
                        point_resource_preclaim_promotion_cpu_samples: 0,
                        max_inflight_tickets: 32,
                        ticket_window_full_wait_requests: 0,
                        ticket_window_full_wait_count: 0,
                        ticket_window_full_wait_ns: 0,
                        max_inflight_tickets_observed: 0,
                        #[cfg(feature = "bench")]
                        progress_diagnostics: None,
                    }),
                    #[cfg(feature = "bench")]
                    worker_cpu_ns_per: None,
                    wal_io_stable: cfg!(feature = "bench").then_some(true),
                    ..WalPipelineRecord::default()
                }),
                ..MeasurementResult::default()
            },
            MeasurementCounters::default(),
        );
        let json = serde_json::to_value(&measurement.record).expect("serialize record");
        assert_eq!(json["measurement"], "concurrent");
        assert_eq!(json["schema"], JSON_SCHEMA_V1);
        assert_eq!(json["params"]["wal_format_version"], 7);
        assert_eq!(json["params"]["wal_io_mode"], "parallel");
        assert_eq!(
            json["params"]["wal_runtime_counters_available"],
            cfg!(feature = "bench")
        );
        if cfg!(feature = "bench") {
            assert_eq!(json["result"]["wal_pipeline"]["frontier_writes"], 2);
            assert_eq!(json["result"]["wal_pipeline"]["frontier_bytes"], 8192);
            assert_eq!(json["result"]["wal_pipeline"]["frontier_write_ns"], 4500);
            assert_eq!(json["result"]["wal_pipeline"]["v8_data_write_call_ns"], 0);
            assert_eq!(
                json["result"]["wal_pipeline"]["sync_coalesce_wait_calls"],
                3
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["sync_coalesce_wait_ns"],
                9000
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["coalesce_ready_target"],
                8
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["coalesce_ready_target_hits"],
                0
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["coalesce_ready_target"],
                8
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["coalesce_ready_target_hits"],
                2
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_durability_enabled"],
                false
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_coalesce_mode"],
                "dynamic"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_durability_enabled"],
                false
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_coalesce_mode"],
                "dynamic"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_coordinator_retry_us"],
                200
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_coordinator_retry_us"],
                200
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_coordinator_retry_mode"],
                "timer"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_coordinator_retry_mode"],
                "timer"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_durability_state_mode"],
                "coordinator"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_durability_state_mode"],
                "coordinator"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_fsync_mode"],
                "io_uring"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_fsync_mode"],
                "io_uring"
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_fsync_sqe_count"],
                0
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_fsync_sqe_count"],
                7
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_data_dsync_cqe_count"],
                0
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_data_dsync_cqe_count"],
                13
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_frontier_dsync_cqe_count"],
                0
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_frontier_dsync_cqe_count"],
                5
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_durability_completion_count"],
                0
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_durability_completion_count"],
                11
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_data_writev_max_iovecs"],
                1
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_data_buffers_completed"],
                19
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_data_sqes_submitted"],
                13
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_data_cqes_completed"],
                13
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_data_writev_sqe_count"],
                3
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_data_writev_buffers_coalesced"],
                9
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["worker_critical_path_enabled"],
                false
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["worker_critical_path_enabled"],
                false
            );
            assert!(
                json["result"]["wal_pipeline"]
                    .get("worker_critical_path")
                    .is_none()
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["data"]["o_direct"],
                true
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["frontier"]["o_direct"],
                false
            );
            assert_eq!(json["result"]["wal_pipeline"]["wal_io_stable"], true);
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_start"]["data"]["inode"],
                11
            );
            assert_eq!(
                json["result"]["wal_pipeline"]["wal_io_end"]["frontier"]["inode"],
                11
            );
        } else {
            assert!(json["result"].get("wal_pipeline").is_none());
        }
        assert!(
            measurement
                .summary
                .contains("wal_format=v7 wal_io=parallel")
        );
        assert!(measurement.summary.contains(if cfg!(feature = "bench") {
            "wal_runtime_counters=available"
        } else {
            "wal_runtime_counters=unavailable"
        }));
        assert!(json.get("phase").is_none());
        assert!(json.get("task").is_none());
        assert!(json.get("latency").is_none());
        assert!(json.get("validation").is_none());
        assert!(json.get("drain").is_none());
    }

    #[test]
    fn v8_digest_metrics_serialize_separately_from_pipeline_counters() {
        let result = MeasurementResult {
            wal_v8_digest: Some(WalV8DigestRecord {
                payload_hash_bytes: 1200,
                payload_hash_cpu_ns: 3400,
                header_batch_hash_cpu_ns: 500,
                ordered_link_hash_cpu_ns: 600,
                post_encode_hash_reread_bytes: 0,
                cpu_timing_sample_rate: 64,
                cpu_timing_sampled_tickets: 3,
            }),
            ..MeasurementResult::default()
        };

        let json = serde_json::to_value(result).expect("serialize v8 digest metrics");
        assert_eq!(json["wal_v8_digest"]["payload_hash_bytes"], 1200);
        assert_eq!(json["wal_v8_digest"]["payload_hash_cpu_ns"], 3400);
        assert_eq!(json["wal_v8_digest"]["header_batch_hash_cpu_ns"], 500);
        assert_eq!(json["wal_v8_digest"]["ordered_link_hash_cpu_ns"], 600);
        assert_eq!(json["wal_v8_digest"]["post_encode_hash_reread_bytes"], 0);
        assert_eq!(json["wal_v8_digest"]["cpu_timing_sample_rate"], 64);
        assert_eq!(json["wal_v8_digest"]["cpu_timing_sampled_tickets"], 3);
        assert!(json.get("wal_pipeline").is_none());
    }

    #[test]
    fn steady_state_json_record_contains_task_validation_and_drain() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let mut measurement = make_measurement(
            &cfg,
            "balanced_zipfian",
            "mixed_closed_loop",
            &options,
            MeasurementParams::default(),
            MeasurementResult {
                measure_elapsed_ms: 1.0,
                ops: Some(2),
                ..MeasurementResult::default()
            },
            MeasurementCounters::default(),
        );
        measurement.record.phase = Some("measurement");
        measurement.record.task = Some(SteadyStateTaskRecord {
            clients: cfg.clients,
            warmup_secs: cfg.warmup_secs,
            measurement_secs: cfg.measurement_secs,
            operation_mix: "get=0.5,put=0.5".to_string(),
            operation_mix_period: 1000,
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            key_selection: "scrambled_zipfian_0.99",
            scan_limit: cfg.scan_limit,
            seed: cfg.seed,
            rng_algorithm: "ChaCha12Rng",
            rng_crate_version: RAND_CHACHA_VERSION,
            seed_derivation: STEADY_STATE_SEED_VERSION,
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            key_format: "be_u64_plus_ascii_zero_padding_20b",
            transaction_hot_set: None,
            transaction_reads: None,
            transaction_updates: None,
            transaction_retries: None,
            transaction_conflict_latency: None,
        });
        measurement.record.validation = Some(ValidationRecord {
            errors: 0,
            read_hits: 1,
            read_misses: 0,
            expected_read_hits: Some(1),
            expected_read_misses: Some(0),
            observed_operation_mix: "get=0.500000,put=0.500000".to_string(),
            scan_count_errors: 0,
            scan_order_errors: 0,
            scan_key_errors: 0,
            transaction_attempts: 0,
            transaction_commits: 0,
            transaction_conflicts: 0,
            selected_operations: 2,
            completed_operations: 2,
            min_completed_operations: 1,
            complete_period_operations: 0,
            tail_operations: 2,
            tail_gets: 1,
            tail_puts: 1,
        });
        measurement.record.drain = Some(DrainRecord {
            flush_drain_ms: 0.0,
            background_drain_ms: None,
            background_drain_status: "not_requested",
        });
        measurement.record.counter_snapshots = Some(CounterSnapshotsRecord {
            before: MeasurementCounters::default(),
            after: MeasurementCounters {
                block_cache_entry_count: 10,
                block_cache_hit_count: 7,
                block_cache_miss_count: 3,
                block_cache_admitted_count: 4,
                block_cache_rejected_count: 1,
                block_cache_evicted_count: 2,
                wal_commit_groups: 5,
                wal_commit_solo_groups: 2,
                wal_commit_buffers: 8,
                wal_commit_bytes: 4096,
                value_cache_hit_count: 2,
                ..MeasurementCounters::default()
            },
        });
        measurement.record.throughput = Some(ThroughputRecord {
            window_secs: 1,
            complete_windows: 2,
            operations: Some(RateWindowRecord {
                total: 10,
                avg_per_sec: 5.0,
                p1_per_sec: 4.0,
                p50_per_sec: 5.0,
                p95_per_sec: 6.0,
                p99_per_sec: 6.0,
                min_per_sec: 4.0,
                max_per_sec: 6.0,
            }),
            reads: Some(RateWindowRecord {
                total: 5,
                avg_per_sec: 2.5,
                p1_per_sec: 2.0,
                p50_per_sec: 2.0,
                p95_per_sec: 3.0,
                p99_per_sec: 3.0,
                min_per_sec: 2.0,
                max_per_sec: 3.0,
            }),
            writes: Some(RateWindowRecord {
                total: 5,
                avg_per_sec: 2.5,
                p1_per_sec: 2.0,
                p50_per_sec: 2.0,
                p95_per_sec: 3.0,
                p99_per_sec: 3.0,
                min_per_sec: 2.0,
                max_per_sec: 3.0,
            }),
            logical_bytes: Some(RateWindowRecord {
                total: 4200,
                avg_per_sec: 2100.0,
                p1_per_sec: 1680.0,
                p50_per_sec: 1680.0,
                p95_per_sec: 2520.0,
                p99_per_sec: 2520.0,
                min_per_sec: 1680.0,
                max_per_sec: 2520.0,
            }),
            read_logical_bytes: Some(RateWindowRecord {
                total: 2100,
                avg_per_sec: 1050.0,
                p1_per_sec: 840.0,
                p50_per_sec: 840.0,
                p95_per_sec: 1260.0,
                p99_per_sec: 1260.0,
                min_per_sec: 840.0,
                max_per_sec: 1260.0,
            }),
            write_logical_bytes: Some(RateWindowRecord {
                total: 2100,
                avg_per_sec: 1050.0,
                p1_per_sec: 840.0,
                p50_per_sec: 840.0,
                p95_per_sec: 1260.0,
                p99_per_sec: 1260.0,
                min_per_sec: 840.0,
                max_per_sec: 1260.0,
            }),
            scan_rows: None,
        });

        let json = serde_json::to_value(&measurement.record).expect("serialize record");
        assert_eq!(json["schema"], JSON_SCHEMA_V2);
        assert_eq!(json["phase"], "measurement");
        assert_eq!(json["task"]["key_selection"], "scrambled_zipfian_0.99");
        assert_eq!(
            json["task"]["operation_mix_scheduler"],
            "per_client_shuffled_period_cycle"
        );
        assert_eq!(json["task"]["rng_crate_version"], RAND_CHACHA_VERSION);
        assert_eq!(
            json["task"]["scramble_function"],
            "splitmix64(rank) % record_count"
        );
        assert_eq!(json["validation"]["read_misses"], 0);
        assert_eq!(json["validation"]["tail_operations"], 2);
        assert_eq!(json["throughput"]["window_secs"], 1);
        assert_eq!(json["throughput"]["operations"]["total"], 10);
        assert_eq!(json["throughput"]["logical_bytes"]["p95_per_sec"], 2520.0);
        assert_eq!(
            json["throughput"]["read_logical_bytes"]["p95_per_sec"],
            1260.0
        );
        assert_eq!(
            json["throughput"]["write_logical_bytes"]["p95_per_sec"],
            1260.0
        );
        assert!(json["throughput"].get("scan_rows").is_none());
        assert_eq!(json["drain"]["background_drain_status"], "not_requested");
        assert_eq!(
            json["counter_snapshots"]["before"]["block_cache_entry_count"],
            0
        );
        assert_eq!(
            json["counter_snapshots"]["after"]["block_cache_entry_count"],
            10
        );
        assert_eq!(
            json["counter_snapshots"]["after"]["block_cache_hit_count"],
            7
        );
        assert_eq!(
            json["counter_snapshots"]["after"]["block_cache_miss_count"],
            3
        );
        assert_eq!(
            json["counter_snapshots"]["after"]["block_cache_admitted_count"],
            4
        );
        assert_eq!(
            json["counter_snapshots"]["after"]["block_cache_rejected_count"],
            1
        );
        assert_eq!(
            json["counter_snapshots"]["after"]["block_cache_evicted_count"],
            2
        );
        assert_eq!(json["counter_snapshots"]["after"]["wal_commit_groups"], 5);
        assert_eq!(
            json["counter_snapshots"]["after"]["wal_commit_solo_groups"],
            2
        );
        assert_eq!(json["counter_snapshots"]["after"]["wal_commit_buffers"], 8);
        assert_eq!(json["counter_snapshots"]["after"]["wal_commit_bytes"], 4096);
        assert_eq!(
            json["counter_snapshots"]["after"]["value_cache_hit_count"],
            2
        );
    }

    #[test]
    fn legacy_write_perf_v1_fixture_parses_without_steady_state_fields() {
        let cfg = legacy_cfg();
        let options = cfg.build_options(false, false);
        let measurement = make_measurement(
            &cfg,
            "fillseq",
            "write",
            &options,
            MeasurementParams {
                num: Some(1000),
                value_size: Some(400),
                threads: Some(1),
                seed: Some(42),
                ..MeasurementParams::default()
            },
            MeasurementResult {
                measure_elapsed_ms: 1.0,
                ops: Some(1000),
                ops_per_sec: Some(1000.0),
                entries: Some(1000),
                entries_per_sec: Some(1000.0),
                writes: Some(1000),
                writes_per_sec: Some(1000.0),
                ..MeasurementResult::default()
            },
            MeasurementCounters::default(),
        );
        let json = serde_json::to_value(&measurement.record).expect("serialize v1 fixture");
        assert!(json.get("counter_snapshots").is_none());
        let record = parse_schema_fixture(json);

        assert_eq!(record.schema, JSON_SCHEMA_V1);
        assert_eq!(record.workload, "fillseq");
        assert!(record.phase.is_none());
        assert!(record.task.is_none());
        assert!(record.validation.is_none());
        assert_eq!(record.result.ops, Some(1000));
    }

    #[test]
    fn validate_json_artifact_accepts_legacy_and_steady_state_rows() {
        let cfg = legacy_cfg();
        let options = cfg.build_options(false, false);
        let legacy = make_measurement(
            &cfg,
            "fillseq",
            "write",
            &options,
            MeasurementParams {
                num: Some(1000),
                value_size: Some(400),
                ..MeasurementParams::default()
            },
            MeasurementResult {
                measure_elapsed_ms: 1.0,
                ops: Some(1000),
                ..MeasurementResult::default()
            },
            MeasurementCounters::default(),
        );
        let steady_state = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        let dir = tempfile::tempdir().expect("tempdir");
        let artifact = dir.path().join("write-perf.jsonl");
        fs::write(
            &artifact,
            format!(
                "{}\n{}\n",
                serde_json::to_string(&legacy.record).expect("serialize legacy"),
                serde_json::to_string(&steady_state).expect("serialize steady-state")
            ),
        )
        .expect("write artifact");

        validate_json_artifact(&artifact).expect("artifact should validate");
    }

    #[test]
    fn validate_json_record_accepts_valid_prepare_golden_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let record = steady_state_prepare_schema_fixture(dir.path());

        validate_json_record(&record).expect("prepare row should validate");
    }

    #[test]
    fn validate_json_record_rejects_prepare_golden_manifest_param_mismatch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = steady_state_prepare_schema_fixture(dir.path());
        record["params"]["value_size"] = serde_json::json!(401);

        let err = validate_json_record(&record).expect_err("prepare row should fail");

        assert!(
            err.to_string()
                .contains("params.value_size must match golden_manifest.value_size")
        );
    }

    #[test]
    fn validate_json_record_rejects_prepare_label_mismatch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = steady_state_prepare_schema_fixture(dir.path());
        record["workload"] = serde_json::json!("point_read_uniform");

        let err = validate_json_record(&record).expect_err("prepare label should fail");

        assert!(
            err.to_string()
                .contains("prepare rows must use workload prepare_golden")
        );
    }

    #[test]
    fn validate_json_record_accepts_valid_embedded_golden_manifest() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] =
            serde_json::to_value(valid_golden_manifest(dir.path(), &cfg, &options))
                .expect("serialize manifest");

        validate_json_record(&record).expect("embedded manifest should validate");
    }

    #[test]
    fn validate_json_record_rejects_tampered_embedded_golden_manifest_digest() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.key_count += 1;
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] = serde_json::to_value(manifest).expect("serialize manifest");

        let err = validate_json_record(&record).expect_err("tampered manifest should fail");

        assert!(
            err.to_string()
                .contains("golden_manifest.manifest_digest does not match")
        );
    }

    #[test]
    fn validate_json_record_rejects_tampered_embedded_golden_manifest_options_hash() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.engine_options_hash = "fnv1a64:0000000000000000".to_string();
        manifest.manifest_digest = golden_manifest_digest(&manifest).expect("digest manifest");
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] = serde_json::to_value(manifest).expect("serialize manifest");

        let err = validate_json_record(&record).expect_err("tampered options hash should fail");

        assert!(
            err.to_string()
                .contains("golden_manifest.engine_options_hash does not match")
        );
    }

    #[test]
    fn validate_json_record_rejects_legacy_hash_with_current_manifest_digest() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut manifest = valid_golden_manifest(dir.path(), &cfg, &options);
        manifest.engine_options_hash =
            legacy_engine_options_hash(&manifest.engine_options).expect("legacy options hash");
        manifest.manifest_digest = golden_manifest_digest(&manifest).expect("current digest");
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] = serde_json::to_value(manifest).expect("serialize manifest");

        let err = validate_json_record(&record).expect_err("hybrid legacy hash should fail");

        assert!(
            err.to_string()
                .contains("golden_manifest.engine_options_hash does not match")
        );
    }

    #[test]
    fn validate_json_record_rejects_embedded_golden_manifest_param_mismatch() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] =
            serde_json::to_value(valid_golden_manifest(dir.path(), &cfg, &options))
                .expect("serialize manifest");
        record["params"]["num"] = serde_json::json!(999);

        let err = validate_json_record(&record).expect_err("manifest params should fail");

        assert!(
            err.to_string()
                .contains("params.num must match golden_manifest.key_count")
        );
    }

    #[test]
    fn validate_json_record_rejects_embedded_golden_manifest_missing_num() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] =
            serde_json::to_value(valid_golden_manifest(dir.path(), &cfg, &options))
                .expect("serialize manifest");
        record["params"]
            .as_object_mut()
            .expect("params object")
            .remove("num");

        let err = validate_json_record(&record).expect_err("missing manifest num should fail");

        assert!(err.to_string().contains("missing `num`"));
    }

    #[test]
    fn validate_json_record_rejects_embedded_golden_manifest_missing_value_size() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] =
            serde_json::to_value(valid_golden_manifest(dir.path(), &cfg, &options))
                .expect("serialize manifest");
        record["params"]
            .as_object_mut()
            .expect("params object")
            .remove("value_size");

        let err =
            validate_json_record(&record).expect_err("missing manifest value size should fail");

        assert!(err.to_string().contains("missing `value_size`"));
    }

    #[test]
    fn validate_json_record_rejects_embedded_golden_manifest_engine_options_mismatch() {
        let cfg = steady_state_schema_cfg();
        let options = cfg.build_options(false, false);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["golden_manifest"] =
            serde_json::to_value(valid_golden_manifest(dir.path(), &cfg, &options))
                .expect("serialize manifest");
        record["engine_options"]["cache_capacity"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("engine options mismatch should fail");

        assert!(
            err.to_string()
                .contains("engine_options must match golden_manifest.engine_options")
        );
    }

    #[test]
    fn validate_json_record_rejects_steady_state_validation_errors() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["validation"]["errors"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("validation errors should fail");

        assert!(err.to_string().contains("validation.errors must be zero"));
    }

    #[test]
    fn validate_json_record_rejects_missing_counter_snapshots() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record
            .as_object_mut()
            .expect("record object")
            .remove("counter_snapshots");

        let err = validate_json_record(&record).expect_err("missing snapshots should fail");

        assert!(err.to_string().contains("missing `counter_snapshots`"));
    }

    #[test]
    fn validate_json_record_rejects_empty_counter_snapshots() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["counter_snapshots"] = serde_json::json!({});

        let err = validate_json_record(&record).expect_err("empty snapshots should fail");

        assert!(err.to_string().contains("missing `before`"));
    }

    #[test]
    fn validate_json_record_rejects_empty_inner_counter_snapshots() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["counter_snapshots"]["before"] = serde_json::json!({});

        let err = validate_json_record(&record).expect_err("empty inner snapshot should fail");

        assert!(
            err.to_string()
                .contains("counter_snapshots.before must match measurement counters schema")
        );
    }

    #[test]
    fn validate_json_record_rejects_counter_delta_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["counter_snapshots"]["after"]["wal_commit_groups"] = serde_json::json!(5);

        let err = validate_json_record(&record).expect_err("counter delta mismatch should fail");

        assert!(err.to_string().contains(
            "counters must equal counter_snapshots.after minus counter_snapshots.before"
        ));
    }

    #[test]
    fn validate_json_record_rejects_decreasing_cumulative_counter_snapshot() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["counter_snapshots"]["before"]["wal_commit_groups"] = serde_json::json!(2);

        let err = validate_json_record(&record).expect_err("decreasing counter should fail");

        assert!(
            err.to_string()
                .contains("counter_snapshots.wal_commit_groups must be monotonic")
        );
    }

    #[test]
    fn validate_json_record_rejects_null_required_object() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["task"] = serde_json::Value::Null;

        let err = validate_json_record(&record).expect_err("null task should fail");

        assert!(err.to_string().contains("`task` must be an object"));
    }

    #[test]
    fn validate_json_record_rejects_empty_task() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["task"] = serde_json::json!({});

        let err = validate_json_record(&record).expect_err("empty task should fail");

        assert!(err.to_string().contains("missing `clients`"));
    }

    #[test]
    fn validate_json_record_rejects_task_param_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["task"]["operation_mix"] = serde_json::json!("get=1.0");

        let err = validate_json_record(&record).expect_err("task/params mismatch should fail");

        assert!(
            err.to_string()
                .contains("task.operation_mix must match params.operation_mix")
        );
    }

    #[test]
    fn validate_json_record_rejects_unknown_steady_state_workload() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["workload"] = serde_json::json!("unknown_steady_state");

        let err = validate_json_record(&record).expect_err("unknown workload should fail");

        assert!(
            err.to_string()
                .contains("unknown steady-state workload `unknown_steady_state`")
        );
    }

    #[test]
    fn validate_json_record_rejects_steady_state_v2_suite_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["suite"] = serde_json::json!("legacy");

        let err = validate_json_record(&record).expect_err("suite mismatch should fail");

        assert!(
            err.to_string()
                .contains("steady-state v2 rows must use suite steady_state")
        );
    }

    #[test]
    fn validate_json_record_rejects_task_shape_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["task"]["operation_mix_scheduler"] = serde_json::json!("closed_loop_scan");

        let err = validate_json_record(&record).expect_err("task shape should fail");

        assert!(
            err.to_string()
                .contains("task.operation_mix_scheduler must match workload")
        );
    }

    #[test]
    fn validate_json_record_rejects_zero_task_operation_mix_period() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["params"]["operation_mix_period"] = serde_json::json!(0);
        record["task"]["operation_mix_period"] = serde_json::json!(0);

        let err = validate_json_record(&record).expect_err("zero period should fail");

        assert!(
            err.to_string()
                .contains("task.operation_mix_period must be greater than zero")
        );
    }

    #[test]
    fn validate_json_record_rejects_measurement_label_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["measurement"] = serde_json::json!("range_scan");

        let err = validate_json_record(&record).expect_err("measurement mismatch should fail");

        assert!(
            err.to_string()
                .contains("point_read_uniform measurement must be point_get")
        );
    }

    #[test]
    fn validate_json_record_rejects_transaction_without_serializable_engine_options() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        record["engine_options"]["serializable"] = serde_json::json!(false);

        let err = validate_json_record(&record).expect_err("serializable option should fail");

        assert!(
            err.to_string()
                .contains("transaction_contention engine_options.serializable must be true")
        );
    }

    #[test]
    fn validate_json_record_rejects_transaction_task_fields_on_non_transaction() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["task"]["transaction_hot_set"] = serde_json::json!(128);

        let err =
            validate_json_record(&record).expect_err("stray transaction task field should fail");

        assert!(
            err.to_string()
                .contains("task.transaction_hot_set is only valid for transaction_contention")
        );
    }

    #[test]
    fn validate_json_record_rejects_point_read_hit_count_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["validation"]["read_hits"] = serde_json::json!(1);
        record["validation"]["expected_read_hits"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("hit count mismatch should fail");

        assert!(
            err.to_string().contains(
                "point_read_uniform validation.read_hits must equal completed_operations"
            )
        );
    }

    #[test]
    fn validate_json_record_rejects_zero_non_idle_operations() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "sustained_ingest",
            measurement: "write_closed_loop",
            key_selection: "unique_sequential",
            operation_mix: "put=1.0",
            operation_mix_scheduler: "closed_loop_unique_sequential",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: None,
            total_nexts: None,
            read_hits: 0,
            read_misses: 0,
            completed_operations: 0,
        });
        record["result"]["ops"] = serde_json::json!(0);
        record["validation"]["min_completed_operations"] = serde_json::json!(0);

        let err = validate_json_record(&record).expect_err("zero operations should fail");

        assert!(
            err.to_string()
                .contains("validation.completed_operations must be greater than zero for non-idle")
        );
    }

    #[test]
    fn validate_json_record_rejects_missing_non_idle_result_ops() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["result"]
            .as_object_mut()
            .expect("result object")
            .remove("ops");

        let err = validate_json_record(&record).expect_err("missing result ops should fail");

        assert!(err.to_string().contains("missing `ops`"));
    }

    #[test]
    fn validate_json_record_rejects_impossible_throughput_total() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["throughput"]["operations"]["total"] = serde_json::json!(129);
        record["throughput"]["operations"]["avg_per_sec"] = serde_json::json!(129.0);
        record["throughput"]["operations"]["p1_per_sec"] = serde_json::json!(129.0);
        record["throughput"]["operations"]["p50_per_sec"] = serde_json::json!(129.0);
        record["throughput"]["operations"]["p95_per_sec"] = serde_json::json!(129.0);
        record["throughput"]["operations"]["p99_per_sec"] = serde_json::json!(129.0);
        record["throughput"]["operations"]["min_per_sec"] = serde_json::json!(129.0);
        record["throughput"]["operations"]["max_per_sec"] = serde_json::json!(129.0);

        let err = validate_json_record(&record).expect_err("impossible throughput should fail");

        assert!(
            err.to_string()
                .contains("throughput.operations.total must not exceed")
        );
    }

    #[test]
    fn validate_json_record_rejects_inconsistent_throughput_average() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["throughput"]["operations"]["avg_per_sec"] = serde_json::json!(1.0);

        let err = validate_json_record(&record).expect_err("bad throughput avg should fail");

        assert!(
            err.to_string()
                .contains("throughput.operations.avg_per_sec must equal total / complete_windows")
        );
    }

    #[test]
    fn validate_json_record_rejects_non_one_second_throughput_windows() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["throughput"]["window_secs"] = serde_json::json!(60);

        let err = validate_json_record(&record).expect_err("window size should fail");

        assert!(err.to_string().contains("throughput.window_secs must be 1"));
    }

    #[test]
    fn validate_json_record_rejects_point_read_write_throughput() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["throughput"]["writes"] = record["throughput"]["operations"].clone();

        let err = validate_json_record(&record).expect_err("point-read writes should fail");

        assert!(
            err.to_string()
                .contains("point_read_uniform throughput.writes must be absent")
        );
    }

    #[test]
    fn validate_json_record_rejects_ingest_read_throughput() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "sustained_ingest",
            measurement: "write_closed_loop",
            key_selection: "unique_sequential",
            operation_mix: "put=1.0",
            operation_mix_scheduler: "closed_loop_unique_sequential",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: None,
            total_nexts: None,
            read_hits: 0,
            read_misses: 0,
            completed_operations: 128,
        });
        record["throughput"]["reads"] = record["throughput"]["operations"].clone();

        let err = validate_json_record(&record).expect_err("ingest reads should fail");

        assert!(
            err.to_string()
                .contains("sustained_ingest throughput.reads must be absent")
        );
    }

    #[test]
    fn validate_json_record_rejects_transaction_throughput_ratio_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        record["throughput"]["writes"] =
            serde_json::to_value(fixture_rate_window(49).expect("rate window"))
                .expect("serialize rate window");

        let err = validate_json_record(&record).expect_err("transaction writes should fail");

        assert!(err.to_string().contains(
            "transaction_contention throughput.writes.total must equal operations.total * task.transaction_updates"
        ));
    }

    #[test]
    fn validate_json_record_rejects_transaction_reconciliation_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        record["validation"]["transaction_attempts"] = serde_json::json!(0);
        record["validation"]["transaction_commits"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("transaction mismatch should fail");

        assert!(
            err.to_string()
                .contains("transaction attempts must equal commits plus conflicts")
        );
    }

    #[test]
    fn validate_json_record_rejects_transaction_attempt_overflow() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        record["validation"]["transaction_attempts"] = serde_json::json!(0);
        record["validation"]["transaction_commits"] = serde_json::json!(u64::MAX);
        record["validation"]["transaction_conflicts"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("attempt overflow should fail");

        assert!(
            err.to_string()
                .contains("transaction commit/conflict sum overflowed")
        );
    }

    #[test]
    fn validate_json_record_rejects_transaction_read_hit_overflow() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        let commits = u64::MAX / 5 + 1;
        record["validation"]["transaction_attempts"] = serde_json::json!(commits);
        record["validation"]["transaction_commits"] = serde_json::json!(commits);
        record["validation"]["selected_operations"] = serde_json::json!(commits);
        record["validation"]["completed_operations"] = serde_json::json!(commits);
        record["validation"]["complete_period_operations"] = serde_json::json!(commits);

        let err = validate_json_record(&record).expect_err("transaction reads should overflow");

        assert!(
            err.to_string()
                .contains("transaction_contention read hit expectation overflowed")
        );
    }

    #[test]
    fn validate_json_record_rejects_transaction_operation_counter_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        record["validation"]["selected_operations"] = serde_json::json!(9);

        let err = validate_json_record(&record).expect_err("transaction counters should fail");

        assert!(err.to_string().contains(
            "transaction_contention selected_operations must equal transaction_attempts"
        ));
    }

    #[test]
    fn validate_json_record_accepts_transaction_latency_counted_by_attempts() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        record["validation"]["transaction_attempts"] = serde_json::json!(12);
        record["validation"]["transaction_conflicts"] = serde_json::json!(2);
        record["validation"]["selected_operations"] = serde_json::json!(12);
        record["latency"]["unsampled_completed_operations"] = serde_json::json!(11);

        validate_json_record(&record).expect("transaction latency should count attempts");
    }

    #[test]
    fn validate_json_record_rejects_transaction_read_hit_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "transaction_contention",
            measurement: "serializable_hot_set",
            key_selection: "uniform_hot_set",
            operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
            operation_mix_scheduler: "closed_loop_serializable_transaction",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(50),
            total_nexts: None,
            read_hits: 50,
            read_misses: 0,
            completed_operations: 10,
        });
        record["validation"]["read_hits"] = serde_json::json!(49);
        record["validation"]["expected_read_hits"] = serde_json::json!(49);

        let err = validate_json_record(&record).expect_err("transaction reads should fail");

        assert!(
            err.to_string().contains(
                "transaction_contention validation.read_hits must equal completed_operations * task.transaction_reads"
            )
        );
    }

    #[test]
    fn validate_json_record_rejects_missing_read_hit_count() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_missing_in_range",
            measurement: "negative_point_get",
            key_selection: "uniform_absent_reserved_padding",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(0),
            total_nexts: None,
            read_hits: 0,
            read_misses: 64,
            completed_operations: 64,
        });
        record["validation"]["read_hits"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("missing-read hit count should fail");

        assert!(
            err.to_string()
                .contains("point_read_missing_in_range validation.read_hits must be zero")
        );
    }

    #[test]
    fn validate_json_record_rejects_missing_read_miss_count_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_missing_in_range",
            measurement: "negative_point_get",
            key_selection: "uniform_absent_reserved_padding",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(0),
            total_nexts: None,
            read_hits: 0,
            read_misses: 64,
            completed_operations: 64,
        });
        record["validation"]["read_misses"] = serde_json::json!(1);
        record["validation"]["expected_read_misses"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("missing-read miss count should fail");

        assert!(err.to_string().contains(
            "point_read_missing_in_range validation.read_misses must equal completed_operations"
        ));
    }

    #[test]
    fn validate_json_record_rejects_range_scan_errors_with_zero_validation_errors() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "range_scan_uniform",
            measurement: "range_scan",
            key_selection: "uniform",
            operation_mix: "scan=1.0",
            operation_mix_scheduler: "closed_loop_scan",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: None,
            total_nexts: Some(320),
            read_hits: 0,
            read_misses: 0,
            completed_operations: 32,
        });
        record["validation"]["scan_count_errors"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("scan counter should fail");

        assert!(
            err.to_string()
                .contains("range_scan_uniform validation.scan_count_errors must be zero")
        );
    }

    #[test]
    fn validate_json_record_rejects_mixed_tail_reconciliation_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["validation"]["tail_operations"] = serde_json::json!(80);
        record["validation"]["tail_gets"] = serde_json::json!(39);
        record["validation"]["tail_puts"] = serde_json::json!(40);

        let err = validate_json_record(&record).expect_err("tail mismatch should fail");

        assert!(
            err.to_string()
                .contains("validation tail_gets plus tail_puts must equal tail_operations")
        );
    }

    #[test]
    fn validate_json_record_rejects_complete_period_tail_sum_overflow() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["validation"]["complete_period_operations"] = serde_json::json!(u64::MAX);
        record["validation"]["tail_operations"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("period/tail overflow should fail");

        assert!(
            err.to_string()
                .contains("validation complete-period and tail operation sum overflowed")
        );
    }

    #[test]
    fn validate_json_record_rejects_tail_get_put_sum_overflow() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["validation"]["selected_operations"] = serde_json::json!(0);
        record["validation"]["complete_period_operations"] = serde_json::json!(0);
        record["validation"]["tail_operations"] = serde_json::json!(0);
        record["validation"]["tail_gets"] = serde_json::json!(u64::MAX);
        record["validation"]["tail_puts"] = serde_json::json!(1);

        let err = validate_json_record(&record).expect_err("tail counter overflow should fail");

        assert!(
            err.to_string()
                .contains("validation tail get/put operation sum overflowed")
        );
    }

    #[test]
    fn validate_json_record_rejects_mixed_operation_count_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["validation"]["read_hits"] = serde_json::json!(41);
        record["validation"]["expected_read_hits"] = serde_json::json!(41);

        let err = validate_json_record(&record).expect_err("mixed counts should fail");

        assert!(err.to_string().contains(
            "balanced_zipfian validation.read_hits must match task operation mix and tail_gets"
        ));
    }

    #[test]
    fn validate_json_record_accepts_aggregate_mixed_tail_from_multiple_clients() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["result"]["ops"] = serde_json::json!(2200);
        record["result"]["found"] = serde_json::json!(1100);
        record["validation"]["read_hits"] = serde_json::json!(1100);
        record["validation"]["expected_read_hits"] = serde_json::json!(1100);
        record["validation"]["selected_operations"] = serde_json::json!(2200);
        record["validation"]["completed_operations"] = serde_json::json!(2200);
        record["validation"]["complete_period_operations"] = serde_json::json!(1000);
        record["validation"]["tail_operations"] = serde_json::json!(1200);
        record["validation"]["tail_gets"] = serde_json::json!(600);
        record["validation"]["tail_puts"] = serde_json::json!(600);
        record["latency"]["unsampled_completed_operations"] = serde_json::json!(2199);
        record["throughput"]["operations"] =
            serde_json::to_value(fixture_rate_window(2200).expect("rate window"))
                .expect("serialize rate window");
        record["throughput"]["reads"] =
            serde_json::to_value(fixture_rate_window(1100).expect("rate window"))
                .expect("serialize rate window");
        record["throughput"]["writes"] =
            serde_json::to_value(fixture_rate_window(1100).expect("rate window"))
                .expect("serialize rate window");

        validate_json_record(&record).expect("aggregate mixed tail should validate");
    }

    #[test]
    fn validate_json_record_rejects_mixed_observed_mix_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "balanced_zipfian",
            measurement: "mixed_closed_loop",
            key_selection: "scrambled_zipfian_0.99",
            operation_mix: "get=0.5,put=0.5",
            operation_mix_scheduler: "per_client_shuffled_period_cycle",
            scramble_function: "splitmix64(rank) % record_count",
            zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
            result_found: Some(40),
            total_nexts: None,
            read_hits: 40,
            read_misses: 0,
            completed_operations: 80,
        });
        record["validation"]["observed_operation_mix"] =
            serde_json::json!("get=1.000000,put=0.000000");

        let err = validate_json_record(&record).expect_err("observed mix should fail");

        assert!(err.to_string().contains(
            "balanced_zipfian observed_operation_mix must match observed get/put counts"
        ));
    }

    #[test]
    fn validate_json_record_rejects_missing_non_idle_latency() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "range_scan_uniform",
            measurement: "range_scan",
            key_selection: "uniform",
            operation_mix: "scan=1.0",
            operation_mix_scheduler: "closed_loop_scan",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: None,
            total_nexts: Some(320),
            read_hits: 0,
            read_misses: 0,
            completed_operations: 32,
        });
        record
            .as_object_mut()
            .expect("record object")
            .remove("latency");

        let err = validate_json_record(&record).expect_err("missing latency should fail");

        assert!(err.to_string().contains("missing `latency`"));
    }

    #[test]
    fn validate_json_record_rejects_latency_count_mismatch() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["latency"]["unsampled_completed_operations"] = serde_json::json!(0);

        let err = validate_json_record(&record).expect_err("latency count should fail");

        assert!(err.to_string().contains(
            "latency samples plus unsampled operations must match validation.selected_operations"
        ));
    }

    #[test]
    fn validate_json_record_rejects_impossible_latency_sample_count() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["latency"]["samples"] = serde_json::json!(128);
        record["latency"]["unsampled_completed_operations"] = serde_json::json!(0);

        let err = validate_json_record(&record).expect_err("sample cadence should fail");

        assert!(
            err.to_string().contains(
                "latency.samples exceeds maximum possible samples for task.clients and latency.sample_every"
            )
        );
    }

    #[test]
    fn validate_json_record_rejects_unordered_latency_percentiles() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "point_read_uniform",
            measurement: "point_get",
            key_selection: "uniform",
            operation_mix: "get=1.0",
            operation_mix_scheduler: "closed_loop_read_only",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: Some(128),
            total_nexts: None,
            read_hits: 128,
            read_misses: 0,
            completed_operations: 128,
        });
        record["latency"]["p99_ms"] = serde_json::json!(0.0);

        let err = validate_json_record(&record).expect_err("latency order should fail");

        assert!(
            err.to_string()
                .contains("latency percentile values must be ordered")
        );
    }

    #[test]
    fn validate_json_record_accepts_idle_without_latency_or_throughput() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "idle",
            measurement: "idle_wait",
            key_selection: "none",
            operation_mix: "idle=1.0",
            operation_mix_scheduler: "idle_wait",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: None,
            total_nexts: None,
            read_hits: 0,
            read_misses: 0,
            completed_operations: 0,
        });
        record
            .as_object_mut()
            .expect("record object")
            .remove("latency");
        record
            .as_object_mut()
            .expect("record object")
            .remove("throughput");
        record["result"]["ops"] = serde_json::json!(0);
        record["validation"]["min_completed_operations"] = serde_json::json!(0);

        validate_json_record(&record).expect("idle row should validate");
    }

    #[test]
    fn validate_json_record_rejects_idle_with_completed_operations() {
        let mut record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "idle",
            measurement: "idle_wait",
            key_selection: "none",
            operation_mix: "idle=1.0",
            operation_mix_scheduler: "idle_wait",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: None,
            total_nexts: None,
            read_hits: 0,
            read_misses: 0,
            completed_operations: 0,
        });
        record
            .as_object_mut()
            .expect("record object")
            .remove("latency");
        record
            .as_object_mut()
            .expect("record object")
            .remove("throughput");
        record["result"]["ops"] = serde_json::json!(100);
        record["validation"]["completed_operations"] = serde_json::json!(100);
        record["validation"]["min_completed_operations"] = serde_json::json!(0);

        let err = validate_json_record(&record).expect_err("busy idle row should fail");

        assert!(
            err.to_string()
                .contains("idle validation.completed_operations must be zero")
        );
    }

    #[test]
    fn steady_state_schema_fixtures_parse_required_workload_shapes() {
        let fixtures = [
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "point_read_uniform",
                measurement: "point_get",
                key_selection: "uniform",
                operation_mix: "get=1.0",
                operation_mix_scheduler: "closed_loop_read_only",
                scramble_function: "none",
                zipfian_exponent: None,
                result_found: Some(128),
                total_nexts: None,
                read_hits: 128,
                read_misses: 0,
                completed_operations: 128,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "point_read_zipfian",
                measurement: "point_get",
                key_selection: "scrambled_zipfian_0.99",
                operation_mix: "get=1.0",
                operation_mix_scheduler: "closed_loop_read_only",
                scramble_function: "splitmix64(rank) % record_count",
                zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
                result_found: Some(128),
                total_nexts: None,
                read_hits: 128,
                read_misses: 0,
                completed_operations: 128,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "point_read_missing_in_range",
                measurement: "negative_point_get",
                key_selection: "uniform_absent_reserved_padding",
                operation_mix: "get=1.0",
                operation_mix_scheduler: "closed_loop_read_only",
                scramble_function: "none",
                zipfian_exponent: None,
                result_found: Some(0),
                total_nexts: None,
                read_hits: 0,
                read_misses: 64,
                completed_operations: 64,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "range_scan_uniform",
                measurement: "range_scan",
                key_selection: "uniform",
                operation_mix: "scan=1.0",
                operation_mix_scheduler: "closed_loop_scan",
                scramble_function: "none",
                zipfian_exponent: None,
                result_found: None,
                total_nexts: Some(320),
                read_hits: 0,
                read_misses: 0,
                completed_operations: 32,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "read_heavy_zipfian",
                measurement: "mixed_closed_loop",
                key_selection: "scrambled_zipfian_0.99",
                operation_mix: "get=0.95,put=0.05",
                operation_mix_scheduler: "per_client_shuffled_period_cycle",
                scramble_function: "splitmix64(rank) % record_count",
                zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
                result_found: Some(76),
                total_nexts: None,
                read_hits: 76,
                read_misses: 0,
                completed_operations: 80,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "balanced_zipfian",
                measurement: "mixed_closed_loop",
                key_selection: "scrambled_zipfian_0.99",
                operation_mix: "get=0.5,put=0.5",
                operation_mix_scheduler: "per_client_shuffled_period_cycle",
                scramble_function: "splitmix64(rank) % record_count",
                zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
                result_found: Some(40),
                total_nexts: None,
                read_hits: 40,
                read_misses: 0,
                completed_operations: 80,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "update_heavy_zipfian",
                measurement: "mixed_closed_loop",
                key_selection: "scrambled_zipfian_0.99",
                operation_mix: "get=0.05,put=0.95",
                operation_mix_scheduler: "per_client_shuffled_period_cycle",
                scramble_function: "splitmix64(rank) % record_count",
                zipfian_exponent: Some(STEADY_STATE_ZIPFIAN_EXPONENT),
                result_found: Some(4),
                total_nexts: None,
                read_hits: 4,
                read_misses: 0,
                completed_operations: 80,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "sustained_ingest",
                measurement: "write_closed_loop",
                key_selection: "unique_sequential",
                operation_mix: "put=1.0",
                operation_mix_scheduler: "closed_loop_unique_sequential",
                scramble_function: "none",
                zipfian_exponent: None,
                result_found: None,
                total_nexts: None,
                read_hits: 0,
                read_misses: 0,
                completed_operations: 128,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "transaction_contention",
                measurement: "serializable_hot_set",
                key_selection: "uniform_hot_set",
                operation_mix: "txn_reads=5,txn_updates=5,txn_retries=0",
                operation_mix_scheduler: "closed_loop_serializable_transaction",
                scramble_function: "none",
                zipfian_exponent: None,
                result_found: Some(640),
                total_nexts: None,
                read_hits: 640,
                read_misses: 0,
                completed_operations: 128,
            }),
            steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "idle",
                measurement: "idle_wait",
                key_selection: "none",
                operation_mix: "idle=1.0",
                operation_mix_scheduler: "idle_wait",
                scramble_function: "none",
                zipfian_exponent: None,
                result_found: None,
                total_nexts: None,
                read_hits: 0,
                read_misses: 0,
                completed_operations: 0,
            }),
        ];

        for fixture in fixtures {
            if fixture["workload"] == "point_read_uniform" {
                assert!(
                    !fixture["result"]
                        .as_object()
                        .unwrap()
                        .contains_key("total_nexts")
                );
            }
            let record = parse_schema_fixture(fixture);
            let task = record.task.expect("steady-state fixture includes task");
            let validation = record
                .validation
                .expect("steady-state fixture includes validation");

            assert_eq!(record.schema, JSON_SCHEMA_V2);
            assert_eq!(record.phase.as_deref(), Some("measurement"));
            assert!(!record.workload.is_empty());
            assert!(!task.operation_mix.is_empty());
            assert!(!task.key_selection.is_empty());
            assert!(!task.operation_mix_scheduler.is_empty());
            assert!(!task.scramble_function.is_empty());
            assert_eq!(record.result.ops, Some(validation.completed_operations));
            if record.workload == "idle" {
                assert_eq!(validation.completed_operations, 0);
            } else {
                assert!(validation.completed_operations >= 1);
            }
            if matches!(
                record.workload.as_str(),
                "point_read_zipfian"
                    | "read_heavy_zipfian"
                    | "balanced_zipfian"
                    | "update_heavy_zipfian"
            ) {
                assert_eq!(task.scramble_function, "splitmix64(rank) % record_count");
                assert_eq!(task.zipfian_exponent, Some(STEADY_STATE_ZIPFIAN_EXPONENT));
            }
            if matches!(
                record.workload.as_str(),
                "read_heavy_zipfian" | "balanced_zipfian" | "update_heavy_zipfian"
            ) {
                assert_eq!(
                    task.operation_mix_scheduler,
                    "per_client_shuffled_period_cycle"
                );
            }
            if record.workload == "transaction_contention" {
                assert_eq!(task.transaction_hot_set, Some(128));
                assert_eq!(task.transaction_reads, Some(5));
                assert_eq!(task.transaction_updates, Some(5));
                assert_eq!(task.transaction_retries, Some(0));
                assert_eq!(task.transaction_conflict_latency, Some(true));
            }
        }
    }

    #[test]
    fn missing_read_fixture_keeps_found_distinct_from_read_hits() {
        let record =
            parse_schema_fixture(steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
                workload: "point_read_missing_in_range",
                measurement: "negative_point_get",
                key_selection: "uniform_absent_reserved_padding",
                operation_mix: "get=1.0",
                operation_mix_scheduler: "closed_loop_read_only",
                scramble_function: "none",
                zipfian_exponent: None,
                result_found: Some(0),
                total_nexts: None,
                read_hits: 0,
                read_misses: 64,
                completed_operations: 64,
            }));
        let validation = record.validation.expect("validation");

        assert_eq!(record.result.found, Some(0));
        assert_eq!(validation.read_hits, 0);
        assert_eq!(validation.read_misses, 64);
        assert_ne!(record.result.found, Some(validation.read_misses));
    }

    #[test]
    fn scan_fixture_keeps_found_unmapped_from_read_hits() {
        let record = steady_state_schema_fixture(SteadyStateSchemaFixtureCase {
            workload: "range_scan_uniform",
            measurement: "range_scan",
            key_selection: "uniform",
            operation_mix: "scan=1.0",
            operation_mix_scheduler: "closed_loop_scan",
            scramble_function: "none",
            zipfian_exponent: None,
            result_found: None,
            total_nexts: Some(320),
            read_hits: 0,
            read_misses: 0,
            completed_operations: 32,
        });
        assert!(!record["result"].as_object().unwrap().contains_key("found"));
        let record = parse_schema_fixture(record);
        let validation = record.validation.expect("validation");

        assert_eq!(record.result.found, None);
        assert_ne!(record.result.found, Some(validation.read_hits));
        assert_eq!(record.result.total_nexts, Some(320));
    }

    #[test]
    fn throughput_record_reports_complete_window_percentiles() {
        let stats = SteadyStateWindowStats {
            rate_windows: vec![
                SteadyStateRateWindow {
                    operations: 10,
                    reads: 8,
                    writes: 2,
                    logical_bytes: 840,
                    read_logical_bytes: 672,
                    write_logical_bytes: 168,
                    scan_rows: 0,
                },
                SteadyStateRateWindow {
                    operations: 20,
                    reads: 12,
                    writes: 8,
                    logical_bytes: 1680,
                    read_logical_bytes: 1008,
                    write_logical_bytes: 672,
                    scan_rows: 0,
                },
                SteadyStateRateWindow {
                    operations: 30,
                    reads: 20,
                    writes: 10,
                    logical_bytes: 2520,
                    read_logical_bytes: 1680,
                    write_logical_bytes: 840,
                    scan_rows: 0,
                },
            ],
            ..SteadyStateWindowStats::default()
        };

        let record = throughput_record(&stats).expect("throughput record");
        let operations = record.operations.expect("operation windows");
        assert_eq!(record.complete_windows, 3);
        assert_eq!(operations.total, 60);
        assert_eq!(operations.avg_per_sec, 20.0);
        assert_eq!(operations.p50_per_sec, 20.0);
        assert_eq!(operations.p95_per_sec, 30.0);
        assert_eq!(record.read_logical_bytes.expect("read bytes").total, 3360);
        assert_eq!(record.write_logical_bytes.expect("write bytes").total, 1680);
        assert!(record.scan_rows.is_none());
    }

    #[test]
    fn merge_grows_rate_windows_to_the_longest_worker() {
        let mut stats = SteadyStateWindowStats::default();
        stats.merge(SteadyStateWindowStats {
            rate_windows: vec![
                SteadyStateRateWindow {
                    operations: 3,
                    ..SteadyStateRateWindow::default()
                },
                SteadyStateRateWindow {
                    operations: 4,
                    ..SteadyStateRateWindow::default()
                },
            ],
            ..SteadyStateWindowStats::default()
        });
        stats.merge(SteadyStateWindowStats {
            rate_windows: vec![SteadyStateRateWindow {
                operations: 5,
                ..SteadyStateRateWindow::default()
            }],
            ..SteadyStateWindowStats::default()
        });

        assert_eq!(stats.rate_windows.len(), 2);
        assert_eq!(stats.rate_windows[0].operations, 8);
        assert_eq!(stats.rate_windows[1].operations, 4);
    }

    #[test]
    fn throughput_record_is_absent_without_windows() {
        assert!(throughput_record(&SteadyStateWindowStats::default()).is_none());
    }

    #[test]
    fn point_read_task_record_describes_read_only_scheduler() {
        let cfg = steady_state_cfg();
        let task =
            steady_state_task_record(&cfg, "get=1.0", 1, "closed_loop_read_only", "uniform", None);

        assert_eq!(task.operation_mix, "get=1.0");
        assert_eq!(task.operation_mix_period, 1);
        assert_eq!(task.operation_mix_scheduler, "closed_loop_read_only");
        assert_eq!(task.key_selection, "uniform");
        assert_eq!(task.scramble_function, "none");
        assert_eq!(task.zipfian_exponent, None);
    }

    #[test]
    fn point_read_operation_mix_rejects_writes() {
        let err = validate_read_only_operation_mix("get=0.5,put=0.5", 1000)
            .expect_err("point reads should reject write mix");

        assert!(err.to_string().contains("require --operation-mix get=1.0"));
    }

    #[test]
    fn point_read_operation_mix_rejects_unknown_zero_ratio_operation() {
        let err = validate_read_only_operation_mix("get=1.0,delete=0.0", 1000)
            .expect_err("point reads should reject unknown operations");

        assert!(err.to_string().contains("do not support delete"));
    }

    #[test]
    fn point_read_operation_mix_accepts_equivalent_get_only() {
        validate_read_only_operation_mix("get=1.0,put=0.0", 1000).expect("read-only mix");
    }

    #[test]
    fn range_scan_operation_mix_rejects_gets() {
        let err = validate_scan_only_operation_mix("scan=0.5,get=0.5", 1000)
            .expect_err("range scans should reject get mix");

        assert!(err.to_string().contains("require --operation-mix scan=1.0"));
    }

    #[test]
    fn range_scan_operation_mix_rejects_unknown_zero_ratio_operation() {
        let err = validate_scan_only_operation_mix("scan=1.0,delete=0.0", 1000)
            .expect_err("range scans should reject unknown operations");

        assert!(err.to_string().contains("do not support delete"));
    }

    #[test]
    fn range_scan_operation_mix_accepts_equivalent_scan_only() {
        validate_scan_only_operation_mix("scan=1.0,get=0.0", 1000).expect("scan-only mix");
    }

    #[test]
    fn write_only_operation_mix_rejects_reads() {
        let err = validate_write_only_operation_mix("put=0.5,get=0.5", 1000)
            .expect_err("write-only workloads should reject read mix");

        assert!(err.to_string().contains("require --operation-mix put=1.0"));
    }

    #[test]
    fn write_only_operation_mix_rejects_unknown_zero_ratio_operation() {
        let err = validate_write_only_operation_mix("put=1.0,delete=0.0", 1000)
            .expect_err("write-only workloads should reject unknown operations");

        assert!(err.to_string().contains("do not support delete"));
    }

    #[test]
    fn write_only_operation_mix_accepts_equivalent_put_only() {
        validate_write_only_operation_mix("put=1.0,get=0.0", 1000).expect("write-only mix");
    }

    #[test]
    fn sustained_ingest_defaults_to_canonical_put_mix() {
        let cfg = steady_state_cfg();
        let (operation_mix, operation_mix_period) =
            resolved_write_only_operation_mix(&cfg).expect("resolve mix");

        assert_eq!(operation_mix, "put=1.0");
        assert_eq!(operation_mix_period, 1);
    }

    #[test]
    fn sustained_ingest_preserves_user_write_only_mix_metadata() {
        let cfg = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--suite",
                "steady-state",
                "--operation-mix",
                "put=1.0,get=0.0",
                "--operation-mix-period",
                "1000",
            ])
            .expect("parse args"),
        );
        let (operation_mix, operation_mix_period) =
            resolved_write_only_operation_mix(&cfg).expect("resolve mix");

        assert_eq!(operation_mix, "put=1.0,get=0.0");
        assert_eq!(operation_mix_period, 1000);
    }

    #[test]
    fn transaction_contention_parses_config_knobs() {
        let cfg = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--suite",
                "steady-state",
                "--bench",
                "transaction_contention",
                "--transaction-hot-set",
                "64",
                "--transaction-reads",
                "3",
                "--transaction-updates",
                "2",
                "--transaction-retries",
                "1",
            ])
            .expect("parse args"),
        );

        assert_eq!(cfg.transaction_hot_set, 64);
        assert_eq!(cfg.transaction_reads, 3);
        assert_eq!(cfg.transaction_updates, 2);
        assert_eq!(cfg.transaction_retries, 1);
        validate_config(&cfg).expect("transaction config");
    }

    #[test]
    fn transaction_contention_rejects_oversized_hot_set() {
        let cfg = HarnessConfig::from_args(
            Args::try_parse_from([
                "write-perf",
                "--suite",
                "steady-state",
                "--num",
                "10",
                "--transaction-hot-set",
                "11",
            ])
            .expect("parse args"),
        );
        let err = validate_config(&cfg).expect_err("hot set above record count should fail");

        assert!(err.to_string().contains("--transaction-hot-set"));
    }

    #[test]
    fn latency_record_reports_min_and_unsampled_operations() {
        let record = latency_record(10, 25, &[3_000_000, 1_000_000, 2_000_000]);

        assert_eq!(record.sample_every, 10);
        assert_eq!(record.samples, 3);
        assert_eq!(record.unsampled_completed_operations, 22);
        assert_eq!(record.min_ms, Some(1.0));
        assert_eq!(record.max_ms, Some(3.0));
    }

    #[test]
    fn reject_zero_num() {
        let cfg = HarnessConfig {
            suite: Suite::Legacy,
            preset_name: "default",
            run_id: "1".to_string(),
            base_path: PathBuf::from("/tmp/write-perf"),
            cleanup: true,
            output: OutputFormat::Json,
            pitr: false,
            pitr_format: None,
            pitr_max_segment_bytes: None,
            pitr_max_unarchived_bytes: None,
            timed_steady: false,
            num: 0,
            reads: 1,
            duration_secs: 1,
            scan_num: 1,
            value_size: 1,
            threads: 1,
            tokio_threads: 4,
            readers: 1,
            seeks: 1,
            seek_nexts: 1,
            seed: 1,
            cache_capacity: 1,
            target_sst_size: 1,
            memtable_limit: 1,
            parallel_scan_max_parallelism: 1,
            parallel_scan_batch_rows: 1,
            parallel_scan_batch_bytes: 1,
            parallel_scan_yield_every_rows: 1,
            parallel_scan_channel_capacity: 1,
            wal_batch_size: 1,
            mixed_batch_threads: None,
            parallel_scan_cache_admission: "bypass".to_string(),
            compaction: CompactionMode::None,
            wal_override: None,
            wal_io_mode: WalIoModeArg::Leader,
            wal_io_mode_explicit: false,
            expected_v8_data_backend: None,
            wal_sync_diagnostics: false,
            wal_durability_cycle_trace: false,
            wal_durability_cycle_client_sample_every: 16,
            wal_hol_diagnostics: false,
            wal_completion_timeline: false,
            wal_completion_timeline_sample_every: None,
            wal_v8_durability_sample_every: None,
            wal_cpu_attribution_sample_every: None,
            producer_stage_probe: None,
            producer_stage_probe_sample_every: None,
            mutex_lock_sample_every: None,
            alloc_sample_every: None,
            mvcc_publication_sample_every: None,
            commit_order_trace_limit: None,
            vlog_override: false,
            profile: false,
            clients: 1,
            warmup_secs: 0,
            measurement_secs: 1,
            operation_mix: None,
            operation_mix_period: 1000,
            scan_limit: 1,
            latency_sample_every: None,
            offered_rate_ops_per_sec: None,
            settle_timeout_secs: None,
            transaction_hot_set: 1,
            transaction_reads: 1,
            transaction_updates: 1,
            transaction_retries: 0,
            prepare_golden: false,
            golden_path: None,
            clone_golden: false,
            num_overridden: false,
            value_size_overridden: false,
        };
        assert!(validate_config(&cfg).is_err());
    }

    #[test]
    fn reject_zero_wal_batch_size() {
        let args =
            Args::try_parse_from(["write-perf", "--wal-batch-size", "0"]).expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("zero wal batch size should fail");
        assert!(err.to_string().contains("--wal-batch-size"));
    }

    #[test]
    fn validate_operation_mix_rejects_invalid_totals() {
        let args = Args::try_parse_from(["write-perf", "--operation-mix", "get=0.5,put=0.4"])
            .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("invalid mix total should fail");
        assert!(err.to_string().contains("sum to 1.0"));
    }

    #[test]
    fn validate_operation_mix_rejects_unrepresentable_ratio() {
        let args = Args::try_parse_from([
            "write-perf",
            "--operation-mix",
            "get=0.3333,put=0.6667",
            "--operation-mix-period",
            "100",
        ])
        .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("unrepresentable mix should fail");
        assert!(err.to_string().contains("not representable"));
    }

    #[test]
    fn validate_operation_mix_accepts_period_slots() {
        let args = Args::try_parse_from([
            "write-perf",
            "--operation-mix",
            "get=0.5,put=0.5",
            "--operation-mix-period",
            "1000",
        ])
        .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        validate_config(&cfg).expect("valid mix");
    }

    #[test]
    fn steady_state_rejects_zero_clients() {
        let args =
            Args::try_parse_from(["write-perf", "--suite", "steady-state", "--clients", "0"])
                .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("zero clients should fail");

        assert!(err.to_string().contains("--clients must be > 0"));
    }

    #[test]
    fn steady_state_rejects_zero_latency_sample_every() {
        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--latency-sample-every",
            "0",
        ])
        .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("zero latency sample period should fail");

        assert!(
            err.to_string()
                .contains("--latency-sample-every must be > 0")
        );
    }

    #[test]
    fn steady_state_rejects_zero_settle_timeout() {
        let args = Args::try_parse_from([
            "write-perf",
            "--suite",
            "steady-state",
            "--prepare-golden",
            "--golden-path",
            "/tmp/toykv-golden",
            "--settle-timeout-secs",
            "0",
        ])
        .expect("parse args");
        let cfg = HarnessConfig::from_args(args);
        let err = validate_config(&cfg).expect_err("zero settle timeout should fail");

        assert!(
            err.to_string()
                .contains("--settle-timeout-secs must be > 0")
        );
    }

    #[cfg(feature = "bench")]
    #[test]
    fn wal_sync_observation_json_exposes_overlap_activity() {
        let observation =
            WalSyncObservationRecord::from(kv_engine_wrapper::mem_table::WalSyncObservation {
                captured_target: 10,
                decision_ticket_start: Some(6),
                written_frontier_start: 10,
                written_frontier_end: 14,
                admitted_ticket_count: 5,
                frames_ready_prefix_tickets: Some(5),
                data_complete_prefix_tickets: Some(4),
                durability_ready_prefix_tickets: Some(4),
                v8_preparation_reserved_bytes: 640,
                next_ticket_present: true,
                next_ticket_frames_ready: true,
                next_ticket_digest_folded: false,
                next_ticket_data_complete: true,
                next_ticket_data_write_elapsed_ns: Some(123_456),
                write_sqes_submitted: 6,
                write_cqes_completed: 4,
                groups_completed: 2,
                groups_covered: 3,
                tickets_covered: Some(4),
                frontier_write_ns: 100_000,
                data_completion_to_frontier_start_ns: Some(20_000),
                duration_ns: 250_000,
                succeeded: true,
                ..kv_engine_wrapper::mem_table::WalSyncObservation::default()
            });

        let json = serde_json::to_value(observation).expect("serialize sync observation");
        assert_eq!(json["captured_target"], 10);
        assert_eq!(json["decision_ticket_start"], 6);
        assert_eq!(json["written_frontier_start"], 10);
        assert_eq!(json["written_frontier_end"], 14);
        assert_eq!(json["admitted_ticket_count"], 5);
        assert_eq!(json["frames_ready_prefix_tickets"], 5);
        assert_eq!(json["data_complete_prefix_tickets"], 4);
        assert_eq!(json["durability_ready_prefix_tickets"], 4);
        assert_eq!(json["v8_preparation_reserved_bytes"], 640);
        assert_eq!(json["next_ticket_present"], true);
        assert_eq!(json["next_ticket_frames_ready"], true);
        assert_eq!(json["next_ticket_digest_folded"], false);
        assert_eq!(json["next_ticket_data_complete"], true);
        assert_eq!(json["next_ticket_data_write_elapsed_ns"], 123_456);
        assert_eq!(json["write_sqes_submitted"], 6);
        assert_eq!(json["write_cqes_completed"], 4);
        assert_eq!(json["groups_completed"], 2);
        assert_eq!(json["groups_covered"], 3);
        assert_eq!(json["tickets_covered"], 4);
        assert_eq!(json["frontier_write_ns"], 100_000);
        assert_eq!(json["fdatasync_ns"], 250_000);
        assert_eq!(json["durability_io_ns"], 350_000);
        assert_eq!(json["data_completion_to_frontier_start_ns"], 20_000);
        assert_eq!(json["duration_ns"], 250_000);
        assert_eq!(json["succeeded"], true);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn unprofiled_wal_pipeline_json_omits_sync_details() {
        let ordinary = WalPipelineRecord {
            sync_count: 3,
            sync_groups_total: None,
            worker_eventfd_notifications: 5,
            worker_eventfd_writes: 3,
            sync_observations: None,
            ..WalPipelineRecord::default()
        };
        let ordinary_json = serde_json::to_value(ordinary).expect("serialize ordinary WAL metrics");
        assert_eq!(ordinary_json["sync_count"], 3);
        assert_eq!(ordinary_json["worker_eventfd_notifications"], 5);
        assert_eq!(ordinary_json["worker_eventfd_writes"], 3);
        assert!(ordinary_json.get("sync_groups_total").is_none());
        assert!(ordinary_json.get("sync_observations").is_none());

        let detailed = WalPipelineRecord {
            sync_count: 3,
            sync_groups_total: Some(4),
            sync_observations: Some(Vec::new()),
            ..WalPipelineRecord::default()
        };
        let detailed_json = serde_json::to_value(detailed).expect("serialize detailed WAL metrics");
        assert_eq!(detailed_json["sync_groups_total"], 4);
        assert_eq!(detailed_json["sync_observations"], serde_json::json!([]));
    }

    #[cfg(feature = "bench")]
    #[test]
    fn worker_critical_path_json_serializes_when_enabled() {
        let mut snap = kv_engine::wal::WalWorkerCriticalPathSnapshot {
            data_apply_deferred_count: 3,
            data_apply_busy_count: 3,
            ready_snapshot_busy_count: 1,
            frontier_prepare_busy_count: 2,
            retry_episode_count: 2,
            retry_deadline_hit_count: 1,
            coordinator_retry_count: 6,
            coordinator_retry_wait_ns: 400_000,
            pending_data_groups_max: 4,
            data_cqe_during_fsync_count: 5,
            cq_pending_before_fdatasync_count: 2,
            cq_arrived_during_fdatasync_count: 3,
            cq_arrived_during_publish_count: 4,
            coalesce_wait_ns: 100_000,
            fsync_submit_syscall_ns: 15_000,
            fsync_submit_return_to_cqe_ns: 235_000,
            fsync_submit_start_to_cqe_ns: 250_000,
            fsync_submit_to_cqe_ns: 250_000,
            publish_lock_wait_ns: 5_000,
            publish_to_durable_ns: 25_000,
            publish_total_ns: 40_000,
            publish_retire_resources_ns: 3_000,
            publish_coordinator_lock_wait_ns: 2_000,
            publish_coordinator_state_update_ns: 12_000,
            publish_coordinator_wake_ns: 6_000,
            publish_mark_durable_ns: 1_500,
            publish_retire_guards_ns: 2_500,
            publish_post_guards_ns: 4_500,
            publish_unattributed_ns: 3_500,
            publish_attribution_overflow_count: 1,
            publish_attribution_overflow_ns: 750,
            cycle_interval_ns: 600_000,
            ppoll_retry_timeout_count: 2,
            ppoll_coalesce_timeout_count: 1,
            ..Default::default()
        };
        snap.data_cqe_to_apply.record(50_000);
        snap.fsync_submit_syscall.record(15_000);
        snap.fsync_submit_return_to_cqe.record(235_000);
        snap.fsync_submit_start_to_cqe.record(250_000);
        snap.publish_lock_wait.record(5_000);
        snap.publish_to_durable.record(25_000);
        snap.publish_total.record(40_000);
        snap.publish_retire_resources.record(3_000);
        snap.publish_coordinator_lock_wait.record(2_000);
        snap.publish_coordinator_state_update.record(12_000);
        snap.publish_coordinator_wake.record(6_000);
        snap.publish_mark_durable.record(1_500);
        snap.publish_retire_guards.record(2_500);
        snap.publish_post_guards.record(4_500);
        snap.publish_unattributed.record(3_500);
        snap.sync_fdatasync_blocking_with_arrived_cqes
            .record(140_000);
        snap.cycle_interval.record(600_000);

        let record = WalPipelineRecord {
            worker_critical_path: Some(snap.summarize()),
            ..WalPipelineRecord::default()
        };
        let json = serde_json::to_value(record).expect("serialize worker critical path");
        let cp = &json["worker_critical_path"];
        assert_eq!(cp["data_apply_deferred_count"], 3);
        assert_eq!(cp["data_apply_busy_count"], 3);
        assert_eq!(cp["ready_snapshot_busy_count"], 1);
        assert_eq!(cp["frontier_prepare_busy_count"], 2);
        assert_eq!(cp["retry_episode_count"], 2);
        assert_eq!(cp["retry_deadline_hit_count"], 1);
        assert_eq!(cp["coordinator_retry_count"], 6);
        assert_eq!(cp["coordinator_retry_wait_ns"], 400_000);
        assert_eq!(cp["pending_data_groups_max"], 4);
        assert_eq!(cp["data_cqe_during_fsync_count"], 5);
        assert_eq!(cp["cq_pending_before_fdatasync_count"], 2);
        assert_eq!(cp["cq_arrived_during_fdatasync_count"], 3);
        assert_eq!(cp["cq_arrived_during_publish_count"], 4);
        assert_eq!(cp["coalesce_wait_ns"], 100_000);
        assert_eq!(cp["fsync_submit_syscall_ns"], 15_000);
        assert_eq!(cp["fsync_submit_return_to_cqe_ns"], 235_000);
        assert_eq!(cp["fsync_submit_start_to_cqe_ns"], 250_000);
        assert_eq!(cp["fsync_submit_to_cqe_ns"], 250_000);
        assert_eq!(cp["publish_lock_wait_ns"], 5_000);
        assert_eq!(cp["publish_to_durable_ns"], 25_000);
        assert_eq!(cp["publish_total_ns"], 40_000);
        assert_eq!(cp["publish_retire_resources_ns"], 3_000);
        assert_eq!(cp["publish_coordinator_lock_wait_ns"], 2_000);
        assert_eq!(cp["publish_coordinator_state_update_ns"], 12_000);
        assert_eq!(cp["publish_coordinator_wake_ns"], 6_000);
        assert_eq!(cp["publish_mark_durable_ns"], 1_500);
        assert_eq!(cp["publish_retire_guards_ns"], 2_500);
        assert_eq!(cp["publish_post_guards_ns"], 4_500);
        assert_eq!(cp["publish_unattributed_ns"], 3_500);
        assert_eq!(cp["publish_attribution_overflow_count"], 1);
        assert_eq!(cp["publish_attribution_overflow_ns"], 750);
        assert_eq!(cp["cycle_interval_ns"], 600_000);
        assert_eq!(cp["ppoll_retry_timeout_count"], 2);
        assert_eq!(cp["ppoll_coalesce_timeout_count"], 1);
        assert_eq!(cp["data_cqe_to_apply"]["count"], 1);
        assert_eq!(cp["fsync_submit_syscall"]["count"], 1);
        assert_eq!(cp["fsync_submit_return_to_cqe"]["count"], 1);
        assert_eq!(cp["fsync_submit_start_to_cqe"]["count"], 1);
        assert_eq!(cp["publish_lock_wait"]["count"], 1);
        assert_eq!(cp["publish_to_durable"]["count"], 1);
        assert_eq!(cp["publish_total"]["count"], 1);
        assert_eq!(cp["publish_retire_resources"]["count"], 1);
        assert_eq!(cp["publish_retire_resources"]["total_ns"], 3_000);
        assert_eq!(cp["publish_coordinator_lock_wait"]["count"], 1);
        assert_eq!(cp["publish_coordinator_lock_wait"]["total_ns"], 2_000);
        assert_eq!(cp["publish_coordinator_state_update"]["count"], 1);
        assert_eq!(cp["publish_coordinator_state_update"]["total_ns"], 12_000);
        assert_eq!(cp["publish_coordinator_wake"]["count"], 1);
        assert_eq!(cp["publish_coordinator_wake"]["total_ns"], 6_000);
        assert_eq!(cp["publish_mark_durable"]["count"], 1);
        assert_eq!(cp["publish_mark_durable"]["total_ns"], 1_500);
        assert_eq!(cp["publish_retire_guards"]["count"], 1);
        assert_eq!(cp["publish_retire_guards"]["total_ns"], 2_500);
        assert_eq!(cp["publish_post_guards"]["count"], 1);
        assert_eq!(cp["publish_post_guards"]["total_ns"], 4_500);
        assert_eq!(cp["publish_unattributed"]["count"], 1);
        assert_eq!(cp["publish_unattributed"]["total_ns"], 3_500);
        assert_eq!(cp["sync_fdatasync_blocking_with_arrived_cqes"]["count"], 1);
        assert_eq!(
            cp["sync_fdatasync_blocking_with_arrived_cqes"]["total_ns"],
            140_000
        );
        assert_eq!(cp["cycle_interval"]["count"], 1);
    }

    #[test]
    fn wal_mixed_point_batch_pitr_validation_and_split_metrics() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("mixed_wal");
        let cfg = HarnessConfig::from_args(Args::try_parse_from([
            "write-perf",
            "--bench",
            "wal_mixed_point_batch",
            "--path",
            path.to_str().expect("utf8 path"),
            "--pitr",
            "--pitr-format",
            "v8",
            "--wal-io-mode",
            "parallel",
            "--num",
            "64",
            "--value-size",
            "64",
            "--threads",
            "4",
            "--mixed-batch-threads",
            "1",
            "--wal-batch-size",
            "4",
            "--latency-sample-every",
            "1",
            "--output",
            "json",
        ])?);
        validate_config(&cfg)?;
        validate_run_mode(&cfg, Some("wal_mixed_point_batch"))?;
        let workloads = select_workloads(Some("wal_mixed_point_batch"), &cfg)?;
        validate_selected_workloads(&cfg, &workloads)?;

        let measurements = match run_wal_mixed_point_batch(&cfg) {
            Ok(measurements) => measurements,
            Err(error)
                if error
                    .chain()
                    .any(|cause| cause.to_string().contains("Function not implemented")) =>
            {
                eprintln!("skipping mixed wal test (io_uring unavailable): {error:#}");
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        assert_eq!(measurements.len(), 1);
        let json = serde_json::to_value(&measurements[0].record)?;
        let mixed = &json["result"]["mixed_wal"];
        assert_eq!(mixed["point_threads"], 3);
        assert_eq!(mixed["batch_threads"], 1);
        assert_eq!(mixed["batch_size"], 4);
        let point_ops = mixed["point_ops"].as_u64().expect("point_ops");
        let batch_entries = mixed["batch_entries"].as_u64().expect("batch_entries");
        assert!(point_ops > 0);
        assert!(batch_entries > 0);
        assert_eq!(point_ops + batch_entries, 64);
        assert!(mixed["point_latency"]["p50_ms"].as_f64().is_some());
        assert!(mixed["batch_latency"]["p50_ms"].as_f64().is_some());
        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn wal_v8_durability_cycle_trace_correlates_slowest_p99_requests() {
        use kv_engine::mem_table::{
            WalV8ClientRequestRecord, WalV8DurabilityCycleRecord, WalV8DurabilityDriverKind,
        };

        let inc = [0xAB; 16];
        let cycles = vec![
            WalV8DurabilityCycleRecord {
                driver: WalV8DurabilityDriverKind::WorkerLocal,
                segment_incarnation: inc,
                cycle_id: 1,
                ticket_start: 0,
                ticket_end: 40,
                t0_first_data_cqe_observed_ns: Some(1_000),
                t0_last_data_cqe_observed_ns: Some(2_000),
                head_ticket_inputs_ready_ns: Some(2_200),
                t1_observed_ready_ns: Some(2_500),
                t2_group_selected_ns: Some(3_000),
                t3_frontier_submitted_ns: Some(3_500),
                t4_frontier_cqe_observed_ns: Some(4_500),
                t5_fsync_submitted_ns: Some(5_000),
                t6_fsync_cqe_observed_ns: Some(25_000),
                t7_durable_published_ns: 26_000,
                prev_cycle_published_ns: None,
                prev_t7_to_t3_ns: None,
                wait_prev_cycle_from_head_ticket_inputs_ready_ns: Some(0),
                wait_prev_cycle_observed_ns: 0,
                prev_cycle_overlap_from_t0_ns: 0,
                wait_coalesce_ns: 300,
                wait_coordinator_retry_ns: 0,
                extent_prepare_ns: 0,
                wait_t1_to_t2_residual_ns: 200,
                t1_to_t2_attribution_overflow: false,
                frontier_overlap_ns: 0,
                fsync_turn_wait_ns: 0,
                pre_sched_unattributed_wait_ns: 0,
            },
            WalV8DurabilityCycleRecord {
                driver: WalV8DurabilityDriverKind::WorkerLocal,
                segment_incarnation: inc,
                cycle_id: 2,
                ticket_start: 40,
                ticket_end: 80,
                t0_first_data_cqe_observed_ns: Some(24_000),
                t0_last_data_cqe_observed_ns: Some(27_000),
                head_ticket_inputs_ready_ns: Some(25_500),
                t1_observed_ready_ns: Some(27_500),
                t2_group_selected_ns: Some(29_000),
                t3_frontier_submitted_ns: Some(29_500),
                t4_frontier_cqe_observed_ns: Some(30_500),
                t5_fsync_submitted_ns: Some(31_000),
                t6_fsync_cqe_observed_ns: Some(61_000),
                t7_durable_published_ns: 62_000,
                prev_cycle_published_ns: Some(26_000),
                prev_t7_to_t3_ns: Some(3_500),
                wait_prev_cycle_from_head_ticket_inputs_ready_ns: Some(500),
                wait_prev_cycle_observed_ns: 0,
                prev_cycle_overlap_from_t0_ns: 2_000,
                wait_coalesce_ns: 1_000,
                wait_coordinator_retry_ns: 0,
                extent_prepare_ns: 0,
                wait_t1_to_t2_residual_ns: 500,
                t1_to_t2_attribution_overflow: false,
                frontier_overlap_ns: 1_500,
                fsync_turn_wait_ns: 500,
                pre_sched_unattributed_wait_ns: 0,
            },
            WalV8DurabilityCycleRecord {
                driver: WalV8DurabilityDriverKind::WorkerLocal,
                segment_incarnation: inc,
                cycle_id: 3,
                ticket_start: 80,
                ticket_end: 100,
                t0_first_data_cqe_observed_ns: Some(60_000),
                t0_last_data_cqe_observed_ns: Some(63_000),
                head_ticket_inputs_ready_ns: Some(61_500),
                t1_observed_ready_ns: Some(63_500),
                t2_group_selected_ns: Some(64_500),
                t3_frontier_submitted_ns: Some(65_000),
                t4_frontier_cqe_observed_ns: Some(66_000),
                t5_fsync_submitted_ns: Some(66_500),
                t6_fsync_cqe_observed_ns: Some(96_500),
                t7_durable_published_ns: 97_500,
                prev_cycle_published_ns: Some(62_000),
                prev_t7_to_t3_ns: Some(3_000),
                wait_prev_cycle_from_head_ticket_inputs_ready_ns: Some(500),
                wait_prev_cycle_observed_ns: 0,
                prev_cycle_overlap_from_t0_ns: 2_000,
                wait_coalesce_ns: 800,
                wait_coordinator_retry_ns: 0,
                extent_prepare_ns: 0,
                wait_t1_to_t2_residual_ns: 200,
                t1_to_t2_attribution_overflow: false,
                frontier_overlap_ns: 0,
                fsync_turn_wait_ns: 0,
                pre_sched_unattributed_wait_ns: 0,
            },
        ];

        let mut resumes = Vec::new();
        for ticket in 0..100u64 {
            let (t7, wait_ns): (u64, u64) = if ticket < 40 {
                (26_000, 10_000 + ticket)
            } else if ticket < 80 {
                (
                    62_000,
                    if ticket == 77 {
                        900_000
                    } else {
                        20_000 + ticket
                    },
                )
            } else {
                (97_500, 30_000 + ticket)
            };
            resumes.push(WalV8ClientRequestRecord {
                segment_incarnation: inc,
                ticket,
                wait_started_ns: t7.saturating_sub(5_000),
                t8_client_resumed_ns: t7 + 1_500,
                wait_ns,
            });
        }

        let summary = summarize_wal_v8_durability_cycle_trace(cycles, 0, resumes, 0, 100, 1, 16);
        assert_eq!(summary.cycle_count, 3);
        assert_eq!(summary.invalid_cycle_order_count, 0);
        assert_eq!(summary.missing_t0_cycle_count, 0);
        assert_eq!(summary.missing_head_ticket_inputs_ready_cycle_count, 0);
        assert_eq!(summary.missing_t1_observed_ready_cycle_count, 0);
        assert_eq!(summary.total_observed_client_waits, 100);
        assert_eq!(summary.slow_client_wait_count, 1);
        assert_eq!(summary.client_sample_every, 16);
        assert_eq!(summary.matched_client_resumes, 100);
        assert_eq!(summary.valid_trace_matched_client_resumes, 100);
        assert_eq!(summary.matched_invalid_cycle_client_resumes, 0);
        assert_eq!(summary.unmatched_client_resumes, 0);
        assert_eq!(summary.invalid_client_resume_order_count, 0);
        assert!((summary.match_ratio - 1.0).abs() < f64::EPSILON);
        assert!((summary.valid_trace_match_ratio - 1.0).abs() < f64::EPSILON);
        assert_eq!(summary.drivers, vec!["worker_local".to_string()]);
        assert_eq!(summary.overlapped_cycle_count, 1);
        assert_eq!(summary.frontier_overlap.max_ns, 1_500);
        assert_eq!(summary.fsync_turn_wait.max_ns, 500);
        assert_eq!(summary.t7_to_t8.p50_ns, 1_500);
        assert_eq!(
            summary.slowest_recorded_wal_waits_sort_by,
            "wal_wait_ns_desc"
        );
        assert_eq!(summary.slowest_recorded_wal_waits.len(), 1);
        let slowest = &summary.slowest_recorded_wal_waits[0];
        assert_eq!(slowest.ticket, 77);
        assert_eq!(slowest.cycle_id, 2);
        assert_eq!(slowest.prev_cycle_id, Some(1));
        assert_eq!(slowest.t7_to_t8_ns, 1_500);
        assert_eq!(
            slowest.cycle_head_ticket_inputs_ready_to_observed_ready_ns,
            Some(2_000)
        );
        assert_eq!(
            slowest.cycle_wait_prev_cycle_from_head_ticket_inputs_ready_ns,
            Some(500)
        );
        assert_eq!(slowest.prev_cycle_t5_to_t6_ns, Some(20_000));
        assert_eq!(slowest.cycle_t5_to_t6_ns, Some(30_000));

        let record = WalPipelineRecord {
            durability_cycle_trace: Some(summary),
            ..WalPipelineRecord::default()
        };
        let json = serde_json::to_value(record).expect("serialize durability cycle trace");
        assert_eq!(json["durability_cycle_trace"]["cycle_count"], 3);
        assert_eq!(
            json["durability_cycle_trace"]["slowest_recorded_wal_waits"][0]["cycle_id"],
            2
        );

        // Invalid cycles must be excluded from correlation and stage stats; non-contiguous
        // predecessors must not be reported as `prev_cycle_id`.
        let invalid_and_gap_cycles = vec![
            WalV8DurabilityCycleRecord {
                driver: WalV8DurabilityDriverKind::Segment,
                segment_incarnation: inc,
                cycle_id: 1,
                ticket_start: 0,
                ticket_end: 10,
                t0_first_data_cqe_observed_ns: Some(1_000),
                t0_last_data_cqe_observed_ns: Some(1_500),
                head_ticket_inputs_ready_ns: Some(1_800),
                t1_observed_ready_ns: Some(2_000),
                t2_group_selected_ns: None,
                t3_frontier_submitted_ns: Some(3_000),
                t4_frontier_cqe_observed_ns: Some(4_000),
                t5_fsync_submitted_ns: Some(5_000),
                t6_fsync_cqe_observed_ns: Some(6_000),
                t7_durable_published_ns: 7_000,
                ..WalV8DurabilityCycleRecord::default()
            },
            WalV8DurabilityCycleRecord {
                driver: WalV8DurabilityDriverKind::Segment,
                segment_incarnation: inc,
                cycle_id: 2,
                ticket_start: 20,
                ticket_end: 30,
                t0_first_data_cqe_observed_ns: None,
                t0_last_data_cqe_observed_ns: None,
                head_ticket_inputs_ready_ns: None,
                t1_observed_ready_ns: Some(12_000),
                t2_group_selected_ns: Some(12_500),
                t3_frontier_submitted_ns: Some(13_000),
                t4_frontier_cqe_observed_ns: Some(14_000),
                t5_fsync_submitted_ns: Some(15_000),
                t6_fsync_cqe_observed_ns: Some(16_000),
                t7_durable_published_ns: 17_000,
                ..WalV8DurabilityCycleRecord::default()
            },
        ];
        let invalid_resumes = vec![
            WalV8ClientRequestRecord {
                segment_incarnation: inc,
                ticket: 5,
                wait_started_ns: 1_000,
                t8_client_resumed_ns: 7_500,
                wait_ns: 900_000,
            },
            WalV8ClientRequestRecord {
                segment_incarnation: inc,
                ticket: 25,
                wait_started_ns: 10_000,
                t8_client_resumed_ns: 17_500,
                wait_ns: 800_000,
            },
        ];
        let invalid_summary = summarize_wal_v8_durability_cycle_trace(
            invalid_and_gap_cycles,
            0,
            invalid_resumes,
            0,
            2,
            2,
            16,
        );
        assert_eq!(invalid_summary.invalid_cycle_order_count, 1);
        assert_eq!(invalid_summary.missing_t0_cycle_count, 1);
        assert_eq!(
            invalid_summary.missing_head_ticket_inputs_ready_cycle_count,
            1
        );
        assert_eq!(invalid_summary.matched_client_resumes, 2);
        assert_eq!(invalid_summary.matched_invalid_cycle_client_resumes, 1);
        assert_eq!(invalid_summary.valid_trace_matched_client_resumes, 1);
        assert_eq!(invalid_summary.t7_to_t8.count, 1);
        assert_eq!(invalid_summary.slowest_recorded_wal_waits.len(), 1);
        assert_eq!(invalid_summary.slowest_recorded_wal_waits[0].ticket, 25);
        assert_eq!(
            invalid_summary.slowest_recorded_wal_waits[0].prev_cycle_id,
            None
        );

        // Overflow in T1->T2 attribution must exclude the wait breakdown while
        // preserving valid I/O stage timings and client correlation.
        let overflow_cycle = vec![WalV8DurabilityCycleRecord {
            driver: WalV8DurabilityDriverKind::WorkerLocal,
            segment_incarnation: inc,
            cycle_id: 4,
            ticket_start: 100,
            ticket_end: 110,
            t0_first_data_cqe_observed_ns: Some(1_000),
            t0_last_data_cqe_observed_ns: Some(1_500),
            head_ticket_inputs_ready_ns: Some(1_800),
            t1_observed_ready_ns: Some(2_000),
            t2_group_selected_ns: Some(2_500),
            t3_frontier_submitted_ns: Some(3_000),
            t4_frontier_cqe_observed_ns: Some(4_000),
            t5_fsync_submitted_ns: Some(5_000),
            t6_fsync_cqe_observed_ns: Some(25_000),
            t7_durable_published_ns: 26_000,
            wait_prev_cycle_observed_ns: 400,
            wait_coalesce_ns: 300,
            wait_coordinator_retry_ns: 0,
            wait_t1_to_t2_residual_ns: 0,
            t1_to_t2_attribution_overflow: true,
            ..WalV8DurabilityCycleRecord::default()
        }];
        let overflow_resumes = vec![WalV8ClientRequestRecord {
            segment_incarnation: inc,
            ticket: 105,
            wait_started_ns: 1_500,
            t8_client_resumed_ns: 27_000,
            wait_ns: 900_000,
        }];
        let overflow_summary = summarize_wal_v8_durability_cycle_trace(
            overflow_cycle,
            0,
            overflow_resumes,
            0,
            1,
            1,
            16,
        );
        assert_eq!(overflow_summary.invalid_cycle_order_count, 0);
        assert_eq!(overflow_summary.t1_to_t2_attribution_overflow_count, 1);
        assert_eq!(overflow_summary.t5_to_t6.count, 1);
        assert_eq!(overflow_summary.t5_to_t6.p50_ns, 20_000);
        assert_eq!(overflow_summary.wait_coalesce.count, 0);
        assert_eq!(overflow_summary.valid_trace_matched_client_resumes, 1);
        let overflow_corr = &overflow_summary.slowest_recorded_wal_waits[0];
        assert!(overflow_corr.cycle_t1_to_t2_attribution_overflow);
        assert_eq!(overflow_corr.cycle_wait_coalesce_ns, None);
        assert_eq!(overflow_corr.cycle_t5_to_t6_ns, Some(20_000));
    }

    #[cfg(feature = "bench")]
    #[test]
    fn async_mvcc_publication_counters_record_preserves_window_delta() {
        let start = kv_engine_wrapper::mvcc::AsyncMvccPublicationCounters {
            calls: 100,
            fast_path_already_published: 5,
            fast_path_in_order: 70,
            slow_path_entries: 25,
            lock_acquisitions: 160,
            repeat_lock_acquisitions: 60,
            notification_waits: 35,
            spurious_wakeups: 10,
        };
        let end = kv_engine_wrapper::mvcc::AsyncMvccPublicationCounters {
            calls: 350,
            fast_path_already_published: 12,
            fast_path_in_order: 245,
            slow_path_entries: 93,
            lock_acquisitions: 550,
            repeat_lock_acquisitions: 200,
            notification_waits: 112,
            spurious_wakeups: 19,
        };
        let record = AsyncMvccPublicationCountersRecord::from(end.saturating_sub(start));
        assert_eq!(
            record,
            AsyncMvccPublicationCountersRecord {
                calls: 250,
                fast_path_already_published: 7,
                fast_path_in_order: 175,
                slow_path_entries: 68,
                lock_acquisitions: 390,
                repeat_lock_acquisitions: 140,
                notification_waits: 77,
                spurious_wakeups: 9,
            }
        );
    }
}
