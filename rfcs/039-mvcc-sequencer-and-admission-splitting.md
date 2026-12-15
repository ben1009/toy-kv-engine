# RFC 039 — MVCC Sequencer & WAL Admission Critical-Section Splitting

Status: Proposed (M0 Design)

Parent RFC: [RFC 035 — Native Async Durability Pipeline & Production Default](035-native-async-durability-pipeline-and-default.md)

## 1. Motivation & Empirical Evidence

Across RFC 035 U5b (`docs/wal/benchmarks/rfc-035-u5b-gcp-20261214/README.md`) and U6d (`docs/wal/benchmarks/rfc-035-u6d-gcp-20261214/README.md`), promoting `WorkerLocal` durability state, `Short` coalescing, `EventDriven` 5 µs coordinator retry, and `EventDriven` `ExtentPending` wakeup reduced `v8_native` `CPU/put` by `-4.20%` to `-18.07%` across all 11 workloads and recovered most of the low/mid-concurrency tail-latency gap (`point8` P99 delta `+33.33%` → `+2.34%`, `point16` P99 delta `+23.74%` → `+5.48%`, `mixed` passing `+6.02%` TPS / `-4.96%` P99).

However, high-concurrency Point writes exhibit a hard throughput plateau shared by both `v8_segment` and `v8_native`:

| Workload | `v8_segment` TPS (U6d) | `v8_native` TPS (U6d) | Δ TPS | `v8_native` API P99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| `point32` | 76,899.9 | 75,266.8 | -2.99% | 1,208.2 |
| `async_c32` | 79,589.6 | 77,230.7 | -3.00% | 1,264.0 |
| `async_c64` | 79,462.0 | 77,232.0 | -2.72% | 1,752.6 |
| `async_c128` | 79,541.1 | 77,186.2 | -2.96% | 2,508.2 |

Scaling async client concurrency 4× (`async_c32` → `async_c128`) produces zero throughput gain (`77,231` → `77,186` ops/s) while API P99 doubles (`1,264` → `2,508 µs`).

In RFC 035 U5b's instrumented `Point32` sequencer-diagnostic runs (`group3_point32_seq_diag`, `--features bench`, `n = 1,562` samples per run, distinct binary from U6d unprofiled production), `LsmMvccInner::admit_v8_point_put` held `self.write_lock` (`MutexLockKind::MvccSequencer`) for **`12.45 µs` mean CPU** (`14.72 µs` mean wall) on `v8_native` (`13.13 µs` CPU / `15.74 µs` wall on `v8_segment`), implying a conditional serial ceiling of `1,000,000 / 12.45 ≈ 80,341` ops/s (`~96.1%` saturated by U6d's `77.2K` ops/s).

**Goal (updated post-M1a.0)**: M1a.0 demonstrated that `~7.42 µs` of the `~11.66 µs` Full-Attribution `sequencer_hold_cpu` was nested substage instrumentation overhead; under outer-only `1/64` sampling, interior `sequencer_hold_cpu` is **`4.238 µs`** (`6.237 µs` interior `hold_wall`), corresponding to conditional capacity estimates of `~236K ops/s` (CPU) and `~160K ops/s` (wall) rather than an `80K` CPU-bound ceiling. This supersedes the original `<= 8.0 µs` critical-section CPU target and shifts RFC 039's primary question to why a `4.24 µs` CPU / `6.24 µs` wall interior critical section still plateaus at `~73–75K ops/s` with `81.52 µs` `sequencer_wait_wall`.

## 2. Current Critical-Section Audit

Inspection of `LsmMvccInner::prepare_v8_point_put` (`kv-engine/src/mvcc.rs:1637`), `LsmMvccInner::admit_v8_point_put` (`kv-engine/src/mvcc.rs:1695-1823`), `WalV8ExtentPreallocator::register_extent_policy` (`kv-engine/src/wal/v8/leader.rs:4075`), and `WalV8ParallelWriter::admit_prepared_point_batch_inner` (`kv-engine/src/wal/v8/leader.rs:16885-17103`) separates what is **already outside** `self.write_lock` from what remains **inside**:

| Operation | Location | Current Status |
| --- | --- | --- |
| WAL Preflight (`preflight_v8_point_put`) | `mvcc.rs:1637` | **Already outside** `write_lock` |
| Point Buffer Preallocation (`try_preallocate_prepared_v8_point_buffer_only`) | `mvcc.rs:1637` | **Already outside** `write_lock` |
| Same-Window `Lookahead` Extent Fast Path (`last_lookahead_extent_start`) | `leader.rs:4075` | **Already lock-free** inside `register_extent_policy()` |
| Frame Encoding & `finish()` | `mvcc.rs:1825` | **Already outside** `write_lock` |
| Timestamp Reservation (`reserve_commit_ts`) | `mvcc.rs:1719` | **Inside** `write_lock` (must be ordered) |
| Timestamp Sampling (`SystemTime::now` + `recorded_at_high_water.lock()`) | `mvcc.rs:1729` | **Inside** `write_lock` (`Mutex`, not atomic clamp) |
| Batch Quota Reservation (`WalV7ReservationOwner::reserve_batch` + `SourceSpoolLimit` reclamation) | `leader.rs:16920` | **Inside** `write_lock` |
| Buffer Allocation Fallback (`DirectBufAllocation::new`) & Permit Transfer | `leader.rs:17008` | **Inside** `write_lock` |
| Coordinator Admission (`coordinator.admit_and_publish_with`, `alloc` lock) | `leader.rs:14847` | **Inside** `write_lock` (must be ordered) |
| Extent Policy Boundary / `FallocateOnly` Registration (`ExtentStateLock`) | `leader.rs:4075` | **Inside** `write_lock` on misses/transitions |
| `WalV8FrameJob` Construction & `ticket_resources` Bookkeeping | `leader.rs:17048-17102` | **Inside** `write_lock` |

> **Important audit notes**:
> 1. `register_extent_policy()` (`leader.rs:4075`) **already** skips `ExtentStateLock` when `policy == WalV8ExtentPolicy::Lookahead && !failed_atomic && last_lookahead_extent_start == first_extent_start && end <= window_end`. RFC 039 must **not** re-implement this fast path; instead, M1/M2 must measure its actual hit rate, boundary-switch cost, `FallocateOnly` lock frequency, and whether `register_extent_policy()`'s `0.41 µs` comes from computation or lock contention.
> 2. `next_pitr_recorded_at()` currently acquires `recorded_at_high_water.lock()` (a `Mutex`), not an atomic clamp.
> 3. `prepare_v8_point_put()` already attempts `try_preallocate_prepared_v8_point_buffer_only` before `write_lock`; M1b must measure its actual preallocation hit rate vs `DirectBufAllocation::new` fallback frequency.

### U5b `Point32` Substage CPU Budget & Attribution Closure (`v8_native`, `r0`/`r1` Means)

*(Computed from U5b raw `result.json` `producer_samples`; `seq_diag.csv` summarizes a subset of these columns.)*

| Substage (`mvcc.rs` / `leader.rs`) | `r0` Mean (µs) | `r1` Mean (µs) | Idealized Movable? |
| --- | ---: | ---: | --- |
| `commit_setup_cpu_ns` (`reserve_commit_ts` + `SystemTime::now` + `recorded_at_high_water.lock()`) | 0.745 | 0.766 | Partial (`SystemTime::now`) |
| `admit_reserve_resources_cpu_ns` (`WalV7ReservationOwner::reserve_batch`) | 1.195 | 1.220 | Yes (~1.208 µs) |
| `admit_data_buffer_acquire_cpu_ns` (`DirectBufAllocation::new` / unwrap) | 0.545 | 0.585 | Yes (~0.565 µs) |
| `admit_coordinator_enter_and_alloc_lock_cpu_ns` | 1.357 | 1.339 | Core ordering (M3 target) |
| `admit_register_callback_cpu_ns` (`register_data_range`) | 0.412 | 0.414 | Measure fast-path hit rate first |
| `admit_ticket_publish_and_signal_cpu_ns` | 0.739 | 0.736 | Core ordering (M3 target) |
| `admit_frame_job_construct_cpu_ns` | 0.321 | 0.345 | Yes (~0.333 µs) |
| `admit_wal_finish_cpu_ns` | 0.376 | 0.402 | Bookkeeping / finish |
| Unexplained `admission_cpu_ns` residual (`admission_cpu_ns - sum(sub-timers)`) | **4.782** | **4.783** | **Needs attribution closure** |
| Outer `sequencer_hold` residual (`sequencer_hold_cpu_ns - commit_setup - admission`) | **1.890** | **1.942** | **Needs attribution closure** |
| **Total `sequencer_hold_cpu_ns`** | **12.362** | **12.532** | **Target: `<= 8.0 µs`** |

**Budget reality check**: Of the `12.447 µs` average `sequencer_hold_cpu_ns`, Quota + Buffer + `FrameJob` total `~2.106 µs` (or `~2.519 µs` if Extent Registration is also counted), `commit_setup` is `~0.756 µs`, other attributed Admission stages are `~2.888 µs`, and **`~6.698 µs` (`> 50%`) remains unattributed** (`~4.783 µs` inside `admission_cpu_ns` + `~1.916 µs` outer residual). Even if all `~2.52 µs` of movable work were *completely* eliminated, `12.45 µs` would only drop to `~9.93 µs` (and less after pre-sequencer validation and ownership handoff). Reaching **`<= 8.0 µs`** therefore requires:
1. **`M1a.0` CPU attribution closure with low-intrusion control**: Distinguish real production overhead (repeated locks, atomics, `MemTable` dispatch, `Arc`/`BTreeMap` work) from nested `AdmissionSubstageTimer` / `WalCpuPhaseTimer` measurement overhead via an outer-only vs nested-subtimer control, and
2. **Conditional `M3` (Ordered Batch Admission Combining / Sequencer–Coordinator consolidation)**: Evaluated if `M1` + `M2` data confirms `sequencer_hold_cpu_ns` remains above `8.0 µs` or downstream lock handoffs still cap throughput.

## 3. Non-Negotiable Correctness Invariants & Pre-Sequencer Resource Lifecycle

Moving resource reservation and buffer acquisition before `self.write_lock` introduces a new intermediate lifecycle state:

```text
Prepared ──► Reserved but Unadmitted (PreparedAdmissionResources: Quota + Buffer, NO commit_ts/ticket)
                  │
                  ├─► Error / commit_gate closed / Segment rotated ──► RAII Drop (release quota + buffer)
                  │
                  └─► Sequencer Admission ──► Admitted ──► Submitted ──► Durable
```

A simple RAII guard alone is insufficient. `PreparedAdmissionResources` **must** bind the reservation to a specific WAL segment incarnation and transfer ownership into admission under these 6 constraints:

1. **Bounded unadmitted reservations**: Cap total quota/buffer bytes held in `Reserved but Unadmitted` state (or bound concurrent preparers) so stalled/excessive concurrent writers cannot exhaust WAL quota before reaching the sequencer.
2. **Segment rotation binding**: `PreparedAdmissionResources` must record the target WAL segment identity/generation; after a rotation, a reservation acquired against an older segment must **never** be consumed by a new segment (it must be dropped/re-acquired against the active segment).
3. **Prompt release on `commit_gate` closure**: When `commit_gate` closes (flush, rotation, checkpoint, shutdown), any `PreparedAdmissionResources` held by waiting writers must be dropped promptly rather than held across barrier drains.
4. **Deadlock-free reclamation (`SourceSpoolLimit`)**: Resource reclamation (`flush_pending_slack_releases()` / `discard_speculative_tail()`) must never wait on a `PreparedAdmissionResources` held by the reclaiming caller itself, and `discard_speculative_tail()` must continue to exclude concurrent coordinate assignment (`coordinator.with_allocation_tail`).
5. **Buffer permit vs WAL buffer memory quota**: Distinguish the two resource classes cleanly:
   - **`Preallocation Permit`** (`leader.rs:187`, `into_data_buffer()`): Bounds pre-admission buffer preallocation concurrency (`preparation → formal resource handoff`), and is intentionally released once `DirectBufAllocation` is handed over so pipeline depth is not artificially throttled until CQE.
   - **`WAL Buffer Memory Quota`**: Covers `formal resource handoff → buffer release` (`io_uring` completion / drop).
   - **Invariant**: Moving buffer fallback or ownership handoff out of `write_lock` must leave **zero accounting gap, leak, or double-charge** across these two phases, without extending `Preallocation Permit` to CQE.
6. **Strict post-admission semantics**: Once admission succeeds (`commit_ts` and `segment_ticket` assigned), any subsequent error must preserve existing `Poison` and `retire_commit_ts` unwind semantics, as well as strict `commit_ts ↔ segment_ticket` total order, monotonic PITR `recorded_at` along `commit_ts`, `commit_gate` barrier linearizability, V4/V7/V8 isolation, and OCC conflict checks.

## 4. Staged Execution Plan (M0 → M4)

- **M0 — Design & Audit (this RFC)**: Document accurate code audit, `PreparedAdmissionResources` lifecycle, CPU budget closure requirement, and staged plan. No runtime changes.
- **M1a.0 — CPU Attribution Closure (Diagnostics Only, Completed 2026-12-14)**:
  - No production logic changes. 25-run `Point32` GCP experiment ([M1a.0 report](../docs/wal/benchmarks/rfc-039-m1a0-gcp-20261214/README.md)) compared outer-only vs full substage attribution: Arm C (`outer_only` `1/64`) measured **`4.238 µs`** interior `seq_hold_cpu` (`6.237 µs` `hold_wall`) vs Arm D (`full` `1/64`) **`11.659 µs`** (`13.691 µs` `hold_wall`). The **`+7.418 µs`** difference (~63.6% of Full Attribution) reflects the cost of enabling nested substage instrumentation (`CLOCK_THREAD_CPUTIME_ID` syscalls, TLS lookups, per-substage stat updates, and diagnostic bookkeeping), without claiming it isolates how much belonged to the original `6.698 µs` residual vs already-attributed substages. Conditional capacity estimates are `~236K ops/s` (CPU) and `~160K ops/s` (wall), while actual throughput is `~73.1K ops/s` (`13.67 µs` inter-op interval) with `81.52 µs` `sequencer_wait_wall`.
  - Arm E hit-rate diagnostics (`TOYKV_BENCH_V8_SEQ_HIT_RATE_DIAG=1`): Point buffer preallocation hit **94.55%** (`94,551` hits / `5,449` permit-exhausted in-lock fallbacks / `0` ineligible); `register_extent_policy()` fast path hit **98.38%** (`98,382` hits / `1,618` `Lookahead` slow-path / `0` `FallocateOnly`).
- **M1a.0b — Sequencer Lock Handoff & Mutex Attribution (Completed 2026-12-14; scheduler runqueue delay & WAL ready/inflight supply split into Track 2 Async Supply Attribution)**:
  - 50-run `Point32` + `Async C32` GCP experiment ([M1a.0b report](../docs/wal/benchmarks/rfc-039-m1a0b-gcp-20261214/README.md), exact time closure verified 5/5 reps):
    - **`Point32` (32 OS threads)**: Handoff Share (`gap_with_waiters_total_ns / trace_window_elapsed_ns`) is **37.77%–37.99%**, Hold Share is **43.21%–44.90%**, Idle Share is **17.98%–18.37%**, `pending_waiters_on_release` averages **9.27–9.76** (`93.7%` nonzero), and `owner_cpu_change_rate` is **99.71%–99.80%** (cross-CPU handoff between adjacent lock owners, not per-thread migration). Together with `5.49–5.63 µs` `gap_with_waiters` matching business hold (`~5.57–5.76 µs`), this provides empirical evidence for evaluating **M3a Batch Admission**.
    - **`Async C32` (32 tasks / 4 Tokio threads)**: Idle Share is **69.22%–69.23%**, Handoff Share is **9.53%–10.03%**, and `pending_waiters_on_release` averages **0.59–0.60** (`p50 = 0.0`), while Arm E still observes `34.7%` sequencer contention (`2.940 µs` mean wait). This indicates insufficient registered lock-waiter supply between bursts rather than a pure handoff bottleneck (candidate causes — Tokio worker thread count, durable wait, MVCC publication, or `v8_native_preparation` permit limits — are tracked in Track 2 Async Supply Attribution).
    - **`v8_extent_state`**: Only `1.9%` contention, `0.10–0.11 µs` mean wait, and `0.22–0.24 µs` mean hold across both workloads.
- **M1a.1 — Quota Reservation + `PreparedAdmissionResources` (Deferred)**:
  - Deferred in favor of `M3a` Batch Admission (M1a.0b showed `38%` handoff share on `Point32` and only `0.22 µs` mean `reservation_owner_admission` wait).
- **M1b — Buffer Fallback Allocation & Timestamp Sampling (Deprioritized)**:
  - Deprioritized (`94.55%` preallocation hit rate in M1a.0; `0.22 µs` mean quota wait in M1a.0b).
- **M2 — Extent Fast Path & Admission Bookkeeping (Deferred)**:
  - `register_extent_policy()` hits the lock-free fast path on `98.38%` of writes (`0` `FallocateOnly`) and `v8_extent_state` shows only `1.9%` contention (`0.11 µs` mean wait, `0.24 µs` mean hold).
- **M3 — Two-Track Optimization**:
  - **Track 1 (`M3a` — Caller-led Natural Batch Admission on `Point32`, Completed PR #724)**: Natural flat combining with zero artificial waiting (`max_batch_size` tested across `1, 2, 4, 8`), amortizing outer `MvccSequencer` lock handoff across concurrent ready writers (inner coordinator admission remains per-request in M3a) while preserving independent `commit_ts`, independent `ticket`, independent error/unwind/poison semantics, and out-of-order DATA execution (no merging into one logical transaction; no dedicated sequencer thread). Waiter stack nodes are pinned with `PhantomPinned` and protected by a `ParkedNodeGuard` (`std::process::abort()` if a waiter ever unwinds while `BATCH_NODE_WAITING`), making that waiter-unwind boundary fail-closed rather than `catch_unwind`-recoverable.
  - **Track 1 Qualification (`M3b` — 60-Run GCP Benchmark, Completed 2026-12-15; Default Remains `MaxBatch=1`)**: 50 formal non-`bench` Release runs + 10 separate diagnostic runs on `c4-standard-16-lssd` ([M3b report](../docs/wal/benchmarks/rfc-039-m3b-gcp-20261215/README.md)). `Point32` (`MaxBatch=8` vs `1`) gained `+1.91%` TPS (`76,456` vs `75,029` ops/s, `5/5` wins) and improved `-12.68%` `P99` / `-14.39%` `P99.9`, while `CPU/put` regressed `+3.28%` (missing the `>= +15%` TPS gate); `Point1` gained `+2.84%` TPS (`CPU/put` `+0.27%`, `P99.9` `+8.30%` regression), `Point8` gained `+4.34%` TPS (`CPU/put` `+1.69%` regression), and `Async C32` changed `-0.57%` TPS (`CPU/put` `+3.78%`, `P99` `+0.37%`, `P99.9` `+7.03%` regressions). Diagnostics confirmed `avg_batch_size` `3.39–3.46` (`-71%` outer lock entries, WAL `fsync` `-13.3%`), while derived device write rate (`669.2–672.3 MiB/s` at `9.00–9.13 KiB/put`) matched GCP's published `660 MiB/s` write-bandwidth ceiling for `c4-standard-16-lssd` (2 × Local SSD). Note that outer `idle_gap` (`~63%`) and `backpressure_stops` (`1,327–1,365`) reflect parked `FlatCombinerQueue` waiters and pre-pop ticket checks rather than zero queued demand or blocked waiters. Coordinator batch allocation is deferred; **M3c** validates `fio` SSD bandwidth and `Point32`/`Point64`/`Async C32` on `c4-standard-24-lssd` (4 × SSD RAID-0, `1,320 MiB/s` ceiling, pinned to `16` vCPUs).
  - **Track 1 & SSD Bandwidth Validation (`M3c` — 30-Run GCP Benchmark on `c4-standard-24-lssd`, Completed 2026-12-15)**: 30 formal non-`bench` Release runs pinned to 16 vCPUs (`taskset -c 0-7,12-19`, 8 physical cores × 2 SMT) on 4× Local SSD RAID-0 ([M3c report](../docs/wal/benchmarks/rfc-039-m3c-gcp-20261215/README.md)). `fio` direct-write measured `1,340.64 MiB/s` (`1 MiB`) and `1,340.97 MiB/s` (`16 KiB`, `85,822 IOPS`). With doubled SSD bandwidth, `Async C32` (`MaxBatch=1`) increased `+15.46%` to `89,057 ops/s` (`700.7 MiB/s` unified `nvme_write_mib / elapsed_s`, `P99 0.907 ms`, `-30.07%` vs `c4-16`), though `P99.9` regressed `+42.43%` (`1.645 -> 2.343 ms`; `MaxBatch=8` recovered `P99.9` to `1.481 ms`). By contrast, `Point32` remained at `76,176` (`MaxBatch=1`) / `75,445` (`MaxBatch=8`) ops/s (`625.3` / `613.7 MiB/s`), and `Point64` gained `+5.56%` with `MaxBatch=8` (`76,446` vs `72,423`, `P99 -48.34%`) while staying on the same `~76.4K` ceiling. Together (noting cross-host/zone differences, `fio` lacking WAL `fsync` semantics, and short `~1.25–1.50 s` run durations), this indicates SSD bandwidth was a major limiter for `Async C32` on `c4-16`, whereas synchronous `wal_concurrent` is bounded by closed-loop pipeline limits. Next step is **M3d — Ticket Window Scaling** (`MAX_PARALLEL_INFLIGHT_TICKETS` `32 / 64 / 128` across `Point32`, `Point64`, `Async C32`, `Async C64` with `>= 30 s` runs).
  - **M3d — Ticket Window Scaling (64-Run GCP Benchmark on `c4-standard-24-lssd`, Completed 2026-12-15)**: 45 formal non-`bench` Release runs + 10 counterbalanced `w=32` regression-control runs + 9 `write-perf-bench` diagnostic runs on 4× Local SSD RAID-0 pinned to 16 vCPUs (`taskset -c 0-7,12-19`, [M3d report](../docs/wal/benchmarks/rfc-039-m3d-gcp-20261215/README.md)). Expanding `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS` (`32 -> 64 -> 128`) eliminated ticket-window full waits (`5,100 -> 0` on `Async C128`; `4,570 -> 0` on `Async C64`) and pushed `Async C64` to `104,994 ops/s` (`+42.83%`, `5/5` wins, `P99 -31.91%`, `CPU/put -1.58%`), `Async C128` to `116,618 ops/s` (`+67.02%`, `5/5` wins, `P99 -35.67%`, `P99.9 -39.97%`, `835.4 MiB/s` `elapsed_s` BW / `978.4 MiB/s` `bench_s` BW), and `Point64` to `75,421 ops/s` at `w=64` (`+16.69%`, `5/5` wins, `P99 -21.41%`, leveling off at `w=64` due to the 64-thread synchronous concurrency cap). `w=32` control (`5d785a22` vs `c597ebe3` on `Async C64`) showed no consistent regression observed (`2/5` wins, `-0.71%` paired median TPS, `-3.76%` unpaired median TPS, `+0.15%` CPU/put, `-1.39%` P99). Formal runs remain short (`0.97–1.89 s`) and exhibited two single-rep outliers (`async_c64` `w=64` `rep3` `107.07 µs` `CPU/put`; `async_c128` `w=128` `rep1` `6.520 ms` `P99.9`). Default remains `32` (deferring `256`) pending **M3e — Ticket Window × Batch Admission** (`30` runs at `w=128`, `MaxBatch {1, 4, 8}` on `Point64` and `Async C128`), a Tokio worker scan (`4 / 8 / 12`), `>= 30 s` steady-state validation, and matched-hardware V7/V8 Segment comparison.
  - **M3e — Ticket Window × Batch Admission (36-Run GCP Benchmark on `c4-standard-24-lssd`, Completed 2026-12-15)**: 30 formal non-`bench` Release runs + 6 `write-perf-bench` diagnostic runs at `w=128` across `MaxBatch {1, 4, 8}` on `Point64` and `Async C128` (`tokio-threads=4`, [M3e report](../docs/wal/benchmarks/rfc-039-m3e-gcp-20261215/README.md)). Removing `w=32` starvation unlocked `M3a` Batch Admission on `Point64`, reaching `87,597 ops/s` at `MaxBatch=4` (`+13.34%`, `5/5` wins, `P99 -37.95%`, `CPU/put +6.18%`) and `90,898 ops/s` at `MaxBatch=8` (`+17.00%`, `5/5` wins, `P99 -38.13%`, `CPU/put +9.37%`, `avg_batch_size = 6.23`, `0` backpressure stops, `fsyncs` `-41.2%`). Conversely, `Async C128` peaked at `MaxBatch=1` (`126,212 ops/s`, `912.5 MiB/s` `elapsed_s` / `1,060.2 MiB/s` `bench_s` BW) and regressed at `MaxBatch=4/8` (`119,673` / `120,325 ops/s`, `-5.21%` / `-5.45%`, `0/5` wins) because `DEFAULT_V8_NATIVE_PREP_PERMITS = 4` (`kv-engine/src/mvcc.rs:37`) and `--tokio-threads 4` together capped concurrent sequencer supply (`avg_batch_size = 1.56–1.57`, `14.55–14.59 µs` queue wait, `5.52–5.56 µs` combiner handoff). Batch Admission does not meet the default-promotion CPU non-regression gate (`+9.37%` `CPU/put` on `Point64` `b=8` and `-5.45%` TPS on `Async C128`); defaults remain `w=32` and `MaxBatch=1`. Next is **M3f — Async Supply Scaling** (`15` formal Tokio runs `{4, 8, 12}` + `20` exploratory `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS` runs `{4, 8, 16, 32}` on `Async C128`, `w=128`, `MaxBatch=1`).
  - **M3f — Async Supply Scaling & Concurrency Scaling Curve (74-Run GCP Benchmark on `c4-standard-24-lssd`, Completed 2026-12-15; Architectural Goal Upgraded to Native Async End-to-End Concurrency Scaling)**: Staged qualification across `write-perf-bench` and `write-perf-prod` at `w=128`, `MaxBatch=1` ([M3f report](../docs/wal/benchmarks/rfc-039-m3f-gcp-20261215/README.md)). Raising `TOYKV_BENCH_V8_NATIVE_PREP_PERMITS` (`4 -> 16`) at `tokio=4` cut `native_preparation_wait` by `-63.2%` (`440.84 -> 162.14 µs/put`), increased `bufs/fsync` (`21.89 -> 27.23`), and boosted `Async C128` (`write-perf-bench`) by `+12.28%` (`113,737 -> 126,507 ops/s`, `5/5` wins), whereas scaling Tokio workers (`4 -> 8 -> 12`) at default `prep=4` (`write-perf-prod`) was flat (`+0.26%` / `-1.52%`) at `+12–19%` `CPU/put` cost. On the `N = 1..128` Concurrency Scaling Curve (`prep=16`, `tokio=8`, `write-perf-bench`), throughput scaled `26.12×` (`4,746 -> 123,955 ops/s`, `E(N) = TPS(N)/(N × TPS(1))` `50.7%` at `N=32` and `20.4%` at `N=128`) with adjacent doubling efficiency `S(N) = TPS(2N)/(2 × TPS(N))` reaching `105.2%` (`2->4`) and `107.2%` (`16->32`) before tapering to `67.9%` (`32->64`) and `59.3%` (`64->128`, `886.67 MiB/s` `elapsed_s` / `1,030.27 MiB/s` `bench_s` BW, `31.56` `bufs/fsync`, `127.55 µs/put` `prep_wait`). RFC 039's primary objective is upgraded from single-point sequencer optimization to **Native Async End-to-End Concurrency Scaling** (targeting `S(N) >= 80%` in pre-hardware-saturation regimes alongside `E(N)`). Next is **M3g — Production Concurrency Scaling (`120` non-`bench` Release runs)**: expose `TOYKV_WAL_V8_NATIVE_PREP_PERMITS` in non-`bench` builds (default `4`), sweep `Tokio Tasks {1, 2, 4, 8, 16, 32, 64, 128}` × `Preparation Permits {4, 8, 16}` × `5` reps at `Tokio Workers = 4`, `w=128`, `MaxBatch=1`.
  - **Track 2 (Async Supply Attribution on `Async C32`)**: Sweep Tokio worker threads (`2, 4, 8, 12`) with per-thread CPU and WAL ready/inflight/permit attribution to isolate the `69.2%` Idle Share cause.
- **M4 — Full Non-Bench Release Qualification (`--no-default-features --release`, Retained)**:
  - Re-run the 11-workload (`v8_segment` vs `v8_native`) GCP matrix on unprofiled production binaries (since `B − A` showed `+8.3%–9.1%` CPU/put from `--features bench`) and re-evaluate RFC 035 default promotion.

## 5. Quantitative Gates, Non-Goals & Follow-Up Registry

- **Primary Sequencer Gate (Replaced post-M1a.0 / M1a.0b)**: The original `<= 8.0 µs` target was defined against full-attribution `group3_point32_seq_diag` (where comparable Arm D measured `11.659 µs`, so Arm C's `4.238 µs` outer-only measurement does not claim the original gate passed). Post-M1a.0b, `M3a` Batch Admission is gated on reducing `Point32` Handoff Share (`gap_with_waiters_total_ns / trace_window_elapsed_ns`, `~38.0%` baseline) and increasing non-`bench` Release `Point32` throughput (`~75.2K ops/s` baseline) without regressing `Point1`/`Point8`, `CPU/put`, or API `P99`.
- **Scaling Gate**: Measurable throughput increase on `Point32` (via `M3a`) and `Async C32–C128` (via Async supply attribution/fix) on non-`bench` Release builds without regressing `Point1`, `Point8`, `CPU/put`, or API `P99`.
- **Safety Gate**: Zero regressions in `Check`, `Test`, `Safety` (ASan/LSan), and `Rolling` CI (recovery, rotation, PITR, serializable OCC).
- **Non-Goals**: No WAL sharding, no Hybrid `fdatasync` drivers, no V8 on-disk format changes; keep `Native Async` unified `io_uring`.
- **Out-of-Scope Follow-Up Registry**: `mvcc.rs` `stop_commit_admission()` currently uses `DRAIN_RECHECK = Duration::from_millis(1)` with `publication_condvar.wait_for(...)` as a missed-wakeup fallback for lock-free publication; this affects barriers/sync/close rather than the Point Put hot path and is tracked separately so RFC 039 remains focused on `admit_v8_point_put`.
