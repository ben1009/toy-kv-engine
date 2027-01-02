# Documentation

Reports and implementation notes are grouped by topic. Feature designs live
in the [RFC directory](../rfcs/).

| Folder | Contents |
| --- | --- |
| [WAL](wal/README.md) | Parallel WAL implementation, adoption, benchmarks, experiments and environment investigations. |
| [Benchmarks](benchmarks/) | Cross-engine comparisons, vLog, range deletion, io_uring and profiling reports. |
| [Backup](backup/) | Incremental backup implementation and benchmarks. |
| [PITR](pitr/) | Point-in-time recovery implementation and performance. |
| [Async](async/) | Async lifecycle measurement and scan findings. |
| [GCP test environment](../infra/gcp/test-environment/README.md) | Terraform setup for a reusable GCP test host with Local SSD and quota preflight. |
| [Plans and specs](superpowers/) | Focused implementation plans and design specifications. |
| [Assets](assets/) | Documentation images. |

Start with the [WAL documentation index](wal/README.md) for the current
parallel WAL policy and its measured results. Ordinary WALs use V4 Parallel;
new PITR WALs use V8 Parallel (defaulting to Candidate Target8 per the
[RFC 028 closeout](wal/rfc-028-v8-candidate-target8-default-20261126.md)), with
V6/V7 available as explicit compatibility preferences. V8 Worker remains the
default DATA backend. Adaptive is opt-in in builds with the `bench` feature.
Dated reports describe their
measured revisions. See the [RFC 031 closeout](../rfcs/031-v8-parallel-point-tail-latency.md)
for the earlier Point tail-latency decision, the
[RFC 034 closeout](../rfcs/034-v8-worker-owned-durability-state.md) for the
`V8 Segment` interim default decision, and
[RFC 035](../rfcs/035-native-async-durability-pipeline-and-default.md) for the
Native Async durability-pipeline optimization and default-promotion plan.

## WAL implementation

- [RFC 039 M7b.3 credit concurrency tests with Loom](wal/rfc-039-loom.md)
- [RFC 039 M5a: WorkerLocal Architecture Audit & Convergence Plan](wal/rfc-039-m5a-workerlocal-architecture-audit.md)
- [RFC 038: Native Async RWF_DSYNC WAL Durability Protocol (proposed, M0)](../rfcs/038-native-async-dsync-wal.md)
- [RFC 037: Native Async Durability Primitives (closed, 343 runs)](../rfcs/037-native-async-durability-primitives.md)
- [RFC 035: Native Async Durability Pipeline & Production Default (proposed)](../rfcs/035-native-async-durability-pipeline-and-default.md)
- [RFC 034 closeout: V8 Worker-Owned Durability State](../rfcs/034-v8-worker-owned-durability-state.md)
- [RFC 034 Closeout 194-run GCP final acceptance report, 2026-12-11](wal/benchmarks/rfc-034-closeout-194-gcp-20261211.md)
- [RFC 031 closeout: V8 Parallel Point tail latency](../rfcs/031-v8-parallel-point-tail-latency.md)
- [RFC 030 B9 final V7/V8 qualification](wal/benchmarks/rfc-030-v8-b9-final-qualification.md)
- [RFC 031 T3 inline completion qualification and offline analysis](wal/benchmarks/rfc-031-t3-inline-worker-completion.md)
- [RFC 028 closeout: V8 Candidate Target8 default promotion](wal/rfc-028-v8-candidate-target8-default-20261126.md)
- [V8 PITR WAL default adoption](wal/rfc-026-v8-default-20261103.md)
- [RFC 024: Parallel WAL Implementation Plan](wal/rfc-024-parallel-wal-implementation-plan.md)
- [RFC 025 Implementation Plan: Parallel WAL with Embedded Frontiers and One Sync](wal/rfc-025-parallel-wal-embedded-frontiers-implementation-plan.md)
- [RFC 026 Implementation Plan: Composable WAL Prefix Digests](wal/rfc-026-implementation-plan.md)
- [V8 Point Progress Ring (F0 stopped after GCP qualification)](../rfcs/027-v8-point-progress-ring.md)
- [RFC 028: V8 Dedicated Durability Driver (D3a not promoted; Candidate Target8 promoted as V8 default)](../rfcs/028-v8-dedicated-durability-driver.md)
- [RFC 027 V8 Point Progress Ring GCP qualification, 2026-11-21](wal/benchmarks/rfc-027-v8-point-progress-ring-gcp-20261121.md)
- [RFC 027 V8 Cursor direct-completion GCP qualification, 2026-11-22](wal/benchmarks/rfc-027-v8-cursor-direct-completion-gcp-20261122.md)
- [RFC 028 V8 Cursor coalescing GCP diagnostic, 2026-11-23](wal/benchmarks/rfc-028-v8-cursor-coalescing-gcp-20261123.md)
- [RFC 028 V8 Cursor coalescing ready-target parameter scan, 2026-11-25](wal/benchmarks/rfc-028-v8-cursor-coalescing-ready-target-scan-gcp-20261125.md)
- [RFC 028 V8 Cursor coalescing small ready-target scan, 2026-11-25](wal/benchmarks/rfc-028-v8-cursor-coalescing-ready-target-small-scan-gcp-20261125.md)
- [RFC 028 V7/V8 final same-host Ready Target4/8 comparison, 2026-11-25](wal/benchmarks/rfc-028-v7-v8-ready-target-final-gcp-20261125.md)
- [RFC 028 V7/V8 Point buffer preallocation same-host GCP qualification, 2026-11-23](wal/benchmarks/rfc-028-v7-v8-point-preallocation-same-host-gcp-20261123.md)
- [RFC 028 V8 Point resource preclaim Stage B GCP A/B — throughput gate failed, 2026-11-23](wal/benchmarks/rfc-028-v8-point-resource-preclaim-stage-b-gcp-20261123.md)
- [RFC 028 V8 Point Resource Preclaim final GCP A/B — Stage B3 missed the Point throughput gate, 2026-11-24](wal/benchmarks/rfc-028-v8-point-resource-preclaim-final-gcp-20261124.md)
- [RFC 028 V8 Point Resource Retirement with Stage A GCP A/B, 2026-11-24](wal/benchmarks/rfc-028-v8-point-resource-retirement-stage-a-c2-gcp-20261124.md)

## Benchmark reports

- [PR #1014 Z3 22-vCPU 3-SSD MVCC Targeted Async Wakeup A/B Benchmark (`bb515427` vs `08408988`, `T=10/20`, 4L2W, `C=3`, 32 runs, 2027-01-02)](wal/benchmarks/z3-v9-pr1014-mvcc-pub-ab-20270102/README.md)
- [PR #1011 Z3 22-vCPU 3-SSD MVCC Async Publication A/B Benchmark (`3aee5a9c` vs `503928bb`, `T=10/20`, 4L2W, `C=3`, 32 runs, 2027-01-02)](wal/benchmarks/z3-v9-pr1011-mvcc-pub-ab-20270102/README.md)
- [PR #1009 Z3 22-vCPU 3-SSD MVCC Async Publication A/B Benchmark (`7fb74e3b` vs `606f36c7`, `T=10/20`, 4L2W, `C=3`, 32 runs, 2027-01-02)](wal/benchmarks/z3-v9-pr1009-mvcc-pub-ab-20270102/README.md)
- [RFC 042 Z3 22-vCPU 3-SSD V9 CPU Affinity & Core Separation Experiment (Arms A–F, `T=10/16/20`, 4L2W, `C=3`, 36 runs, 2027-01-02)](wal/benchmarks/z3-v9-rfc042-22vcpu-cpu-affinity-20270102/README.md)
- [RFC 042 Z3 22-vCPU 3-SSD V9 Experiment A Foreground CPU Attribution (`T=10/16/20`, 4L2W, `C=3`, 24 runs, 2027-01-02)](wal/benchmarks/z3-v9-rfc042-22vcpu-expa-cpu-attr-20270102/README.md)
- [RFC 042 Z3 22-vCPU 3-SSD V9 Experiment B: Archive Concurrency Sweep (`C = 2 / 3 / 4`, 6 × 180 s runs, 2027-01-02)](wal/benchmarks/z3-v9-rfc042-22vcpu-expb-archive-conc-20270102/README.md)
- [RFC 042 Z3 22-vCPU 3-SSD V9 Hardware Scaling, Tokio Sweep & 180 s Sustained Benchmark (49 runs, 2027-01-01)](wal/benchmarks/z3-v9-rfc042-22vcpu-scaling-20270101/README.md)
- [RFC 042 Z3 Dual-SSD V9 Hardware Scaling Benchmark (4/8/16 vCPU & 2L2W/4L2W/4L4W, 30 runs, 2027-01-01)](wal/benchmarks/z3-v9-rfc042-hw-scaling-20270101/README.md)
- [RFC 042 Z3 Dual-SSD V9 Archive Concurrency Sweep & 180 s Backlog Validation (2027-01-01)](wal/benchmarks/z3-v9-rfc042-archive-concurrency-20270101/README.md)
- [RFC 042 PR 7/8 Z3 Dual-SSD V9 Lightweight Seal Qualification (2027-01-01)](wal/benchmarks/z3-v9-rfc042-pr7-qualification-20270101/README.md)
- [RFC 039 M7c A/B v3 Proactive Extent Lookahead & Window Sweep (25 formal + 5 diagnostic runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7c-ab3-gcp-20261216/README.md)
- [RFC 039 M7c A/B v2 Extent-Wait Coalescing Verification (50 formal + 4 diagnostic runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7c-ab2-gcp-20261216/README.md)
- [RFC 039 M7c Direct Tokio Point Producer A/B Verification (50 formal + 2 diagnostic runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7c-ab-gcp-20261216/README.md)
- [RFC 039 M7b.5 Experiment 3 2x2 Sequencer x Executor Factorial (20 formal runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7b5-exp3-gcp-20261216/README.md)
- [RFC 039 M7b.5 Experiment 2 Preparation Permit Sweep (18 formal + 3 diagnostic runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7b5-exp2-gcp-20261216/README.md)
- [RFC 039 M7b.5 Experiment 1 Tokio Worker Sweep (24 formal + 4 diagnostic runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7b5-gcp-20261216/README.md)
- [RFC 039 M7b.4 Non-Blocking Admission A/B/C Verification (75 formal + 2 diagnostic runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7b4-gcp-20261216/README.md)
- [RFC 039 M7a Async Resource Credit A/B Verification (50 runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-16)](wal/benchmarks/rfc-039-m7a-gcp-20261216/README.md)
- [RFC 039 M4b Matched-Config `V8 Segment` vs `V8 Native Async` Comparison (60 runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-15)](wal/benchmarks/rfc-039-m4b-matched-gcp-20261215/README.md)
- [RFC 039 M4a Matched-Hardware Three-Way Comparison (`V7` vs `V8 Segment` vs `V8 Native Async`, 180 runs on GCP `c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-15)](wal/benchmarks/rfc-039-m4a-3way-gcp-20261215/README.md)
- [RFC 039 M3g Production Concurrency Scaling 120-run qualification on GCP (`c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-15)](wal/benchmarks/rfc-039-m3g-gcp-20261215/README.md)
- [RFC 039 M3f Async Supply Scaling & Concurrency Scaling Curve 74-run qualification on GCP (`c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-15)](wal/benchmarks/rfc-039-m3f-gcp-20261215/README.md)
- [RFC 039 M3e Ticket Window × Batch Admission 36-run qualification on GCP (`c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-15)](wal/benchmarks/rfc-039-m3e-gcp-20261215/README.md)
- [RFC 039 M3d Ticket Window Scaling 64-run qualification on GCP (`c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-15)](wal/benchmarks/rfc-039-m3d-gcp-20261215/README.md)
- [RFC 039 M3c 4× SSD Bandwidth Validation (`c4-standard-24-lssd`, 16 vCPUs pinned, 2026-12-15)](wal/benchmarks/rfc-039-m3c-gcp-20261215/README.md)
- [RFC 039 M3b Caller-Led Natural Batch Admission 60-run qualification on GCP (2026-12-15)](wal/benchmarks/rfc-039-m3b-gcp-20261215/README.md)
- [RFC 035 U6a Native Async 40-run critical-path attribution on GCP (2026-12-14)](wal/benchmarks/rfc-035-u6a-gcp-20261214/README.md)
- [RFC 035 U6b Event-Driven `ExtentPending` 40-run A/B on GCP (2026-12-14)](wal/benchmarks/rfc-035-u6b-gcp-20261214/README.md)
- [RFC 035 U6d Non-Bench Production Verification 110-run A/B on GCP (2026-12-14)](wal/benchmarks/rfc-035-u6d-gcp-20261214/README.md)
- [RFC 039 M1a.0 Sequencer CPU Attribution Closure 25-run diagnostic on GCP (2026-12-14)](wal/benchmarks/rfc-039-m1a0-gcp-20261214/README.md)
- [RFC 039 M1a.0b Sequencer Lock Handoff Attribution 50-run diagnostic on GCP (2026-12-14)](wal/benchmarks/rfc-039-m1a0b-gcp-20261214/README.md)
- [RFC 035 U5b productionized V8 Native Async 204-run qualification on GCP (2026-12-14)](wal/benchmarks/rfc-035-u5b-gcp-20261214/README.md)
- [RFC 038 M2d contiguous ready DATA `writev + RWF_DSYNC` coalescing on `batch16` and `point1` (GCP, 2026-12-14)](wal/benchmarks/rfc-038-m2d-gcp-20261214/README.md)
- [RFC 038 M4a `SlidingInitialize` vs `SlidingPointLookahead` on `batch16` (GCP, 2026-12-14)](wal/benchmarks/rfc-038-m4a-gcp-20261214/README.md)
- [RFC 038 M2b & M2c `batch16` kernel trace and 2×2 factorial study on GCP, 2026-12-14](wal/benchmarks/rfc-038-m2bc-gcp-20261214/README.md)
- [RFC 038 M1 Native Async `RWF_DSYNC` WAL 78-run A/B/C study on GCP, 2026-12-14](wal/benchmarks/rfc-038-m1-gcp-20261214/README.md)
- [RFC 037 M2 4 KiB and unwritten-extent durability study on GCP, 2026-12-13](wal/benchmarks/rfc-037-m2-gcp-20261213/README.md)
- [RFC 037 M1b matched-throughput and kernel diagnostics on GCP, 2026-12-13](wal/benchmarks/rfc-037-m1b-gcp-20261213/README.md)
- [RFC 037 M1 durability primitives on GCP, 2026-12-13](wal/benchmarks/rfc-037-m1-gcp-20261213/README.md)
- [Crud-bench: ToyKV vs Fjall (matched config)](benchmarks/bench-report-crud-bench-fjall.md)
- [Crud-bench: ToyKV vs RocksDB](benchmarks/bench-report-crud-bench-rocksdb.md)
- [DeleteRange Performance Report](benchmarks/bench-report-deleterange.md)
- [VLog Performance Benchmark Report](benchmarks/bench-report-vlog.md)
- [Io_uring Benchmark Results](benchmarks/io-uring-bench.md)
- [Performance Profiling Report](benchmarks/perf-profile.md)
- [GCP Free Trial WAL benchmark runner](wal/benchmarks/gcp-free-trial-wal-bench.md)
- [RFC 028 V8 D2 Candidate Target8 80-run qualification on GCP, 2026-11-26](wal/benchmarks/rfc-028-v8-d2-qualification-gcp-20261126.md)
- [RFC 028 V8 equal-throughput paced latency verification on GCP, 2026-11-26](wal/benchmarks/rfc-028-v8-equal-throughput-gcp-20261126.md)
- [V8 Worker Completion Cycle GCP diagnostic and A/B, 2026-11-30](wal/benchmarks/v8-worker-completion-cycle-gcp-20261130.md)
- [V8 durability follower waiter reuse GCP A/B, 2026-12-01](wal/benchmarks/v8-follower-waiter-reuse-gcp-20261201.md)
- [RFC 028 V8 Cursor coalescing GCP diagnostic, 2026-11-23](wal/benchmarks/rfc-028-v8-cursor-coalescing-gcp-20261123.md)
- [RFC 028 V7/V8 final same-host Ready Target4/8 comparison, 2026-11-25](wal/benchmarks/rfc-028-v7-v8-ready-target-final-gcp-20261125.md)
- [GCP V8 point sync diagnostic, 2026-11-10](wal/benchmarks/rfc-026-v8-point-sync-gcp-20261110.md)
- [GCP V8 FRONTIER I/O A/B, 2026-11-11](wal/benchmarks/rfc-026-v8-frontier-io-ab-gcp-20261111.md)
- [GCP V7/V8 CPU affinity, 2026-11-11](wal/benchmarks/rfc-026-v7-v8-cpu-affinity-gcp-20261111.md)
- [GCP V8 ordering HOL diagnostics, 2026-11-12](wal/benchmarks/rfc-026-v8-ordering-hol-gcp-20261112.md)
- [GCP V7/V8 Point CPU and scheduler diagnosis, 2026-11-13](wal/benchmarks/rfc-026-v7-v8-point-perf-sched-gcp-20261113.md)
- [GCP V7/V8 Point durability phase comparison, 2026-11-15](wal/benchmarks/rfc-026-v7-v8-durability-phases-gcp-20261115.md)
- [GCP V7/V8 durability critical-path test, 2026-11-15](wal/benchmarks/rfc-026-v7-v8-durability-critical-path-gcp-20261115.md)
- [GCP V7/V8 sync-descriptor and fdatasync diagnostic, 2026-11-16](wal/benchmarks/rfc-026-v7-v8-sync-fd-gcp-20261116.md)
- [GCP V8 unwritten-extent and JBD2 diagnostic, 2026-11-16](wal/benchmarks/rfc-026-v8-unwritten-extent-jbd2-gcp-20261116.md)
- [GCP V7/V8 cross-host Point FRONTIER qualification, 2026-11-17](wal/benchmarks/rfc-026-v7-v8-cross-host-point-frontier-gcp-20261117.md)
- [GCP V7/V8 Point durability attribution, 2026-11-17](wal/benchmarks/rfc-026-v7-v8-point-durability-attribution-gcp-20261117.md)
- [GCP V7/V8 Point thread-sample reanalysis, 2026-11-17](wal/benchmarks/rfc-026-v7-v8-point-thread-sample-reanalysis-gcp-20261117.md)
- [GCP V8 pre-publish retirement lock-scope A/B, 2026-11-17](wal/benchmarks/rfc-026-v8-retirement-lock-scope-gcp-20261117.md)
- [GCP V8 Point retirement credit batching A/B, 2026-11-17](wal/benchmarks/rfc-026-v8-point-retirement-credit-batching-gcp-20261117.md)
- [GCP V7/V8 hot-mutex diagnostics, 2026-11-18](wal/benchmarks/rfc-026-v7-v8-hot-mutex-gcp-20261118.md)
- [GCP V7/V8 Point CPU attribution and sampler control, 2026-11-18](wal/benchmarks/rfc-026-v7-v8-point-cpu-attribution-gcp-20261118.md)
- [GCP V7/V8 Point Producer critical-path diagnosis, 2026-11-19](wal/benchmarks/rfc-026-v7-v8-point-producer-critical-path-gcp-20261119.md)
- [GCP V8 Point Admission and sequencer breakdown, 2026-11-19](wal/benchmarks/rfc-026-v8-point-admission-sequencer-gcp-20261119.md)
- [GCP V7/V8 sync decision snapshots, 2026-11-19](wal/benchmarks/rfc-026-v7-v8-sync-decision-snapshots-gcp-20261119.md)
- [GCP V7/V8 DATA completion timeline, 2026-11-19](wal/benchmarks/rfc-026-v7-v8-data-completion-timeline-gcp-20261119.md)
- [GCP V8 Solo Direct DATA qualification (RFC 029 B5), 2026-12-01](wal/benchmarks/v8-solo-direct-b5-gcp-20261201.md)
- [RFC 030 B4 Adaptive DATA Backend GCP qualification, 2026-12-02](wal/benchmarks/rfc-030-v8-adaptive-b4-gcp-20261202.md)
- [RFC 030 B4 Round-2 Adaptive DATA Backend GCP qualification (60 paired + 4 diagnostic), 2026-12-02](wal/benchmarks/rfc-030-v8-adaptive-b4-r2-gcp-20261202.md)
- [GCP V7/V8 DATA completion handoff retest, 2026-11-19](wal/benchmarks/rfc-026-v7-v8-completion-handoff-retest-gcp-20261119.md)
- [GCP V7/V8 Point DATA submission and HOL timeline rerun, 2026-11-19](wal/benchmarks/rfc-026-v7-v8-point-data-completion-hol-rerun-gcp-20261119.md)
- [GCP V7/V8 Point same-ticket DATA HOL diagnosis, 2026-11-20](wal/benchmarks/rfc-026-v7-v8-point-hol-ticket-gcp-20261120.md)
- [GCP V7/V8 Point CPU attribution retest, 2026-11-20](wal/benchmarks/rfc-026-v7-v8-point-cpu-attribution-gcp-20261120.md)
- [GCP V7/V8 cumulative writer-stage CPU, 2026-11-20](wal/benchmarks/rfc-026-v7-v8-writer-stage-cpu-gcp-20261120.md)
- [GCP V8 Point 3 μs DATA Group Join, 2026-11-20](wal/benchmarks/rfc-026-v8-point-short-group-join-gcp-20261120.md)
- [GCP V8 Point ticket lookup A/B, 2026-11-20](wal/benchmarks/rfc-026-v8-ticket-index-gcp-20261120.md)
- [GCP V8 Lookahead extent-policy scan diagnostic, 2026-11-18](wal/benchmarks/rfc-026-v8-lookahead-policy-scan-gcp-20261118.md)
- [GCP V8 extent-policy Vec A/B, 2026-11-18](wal/benchmarks/rfc-026-v8-extent-policy-vec-ab-gcp-20261118.md)
- [GCP V8 durability phase sampling, 2026-11-13](wal/benchmarks/rfc-026-v8-durability-sampling-gcp-20261113.md)
- [GCP V7/V8 Point MVCC publication and sampler overhead, 2026-11-14](wal/benchmarks/rfc-026-v7-v8-mvcc-publication-gcp-20261114.md)
- [GCP V7/V8 Point MVCC publication path diagnostics, 2026-11-14](wal/benchmarks/rfc-026-v7-v8-mvcc-publication-paths-gcp-20261114.md)
- [GCP V8 sliding extent initialization, 2026-11-12](wal/benchmarks/rfc-026-v8-sliding-initialize-gcp-20261112.md)
- [GCP V8 sliding fallocate full matrix, 2026-11-12](wal/benchmarks/rfc-026-v8-sliding-fallocate-matrix-gcp-20261112.md)
- [GCP V8 sliding fallocate window comparison, 2026-11-15](wal/benchmarks/rfc-026-v8-extent-window-gcp-20261115.md)

## Backup

- [RFC 022 Backup Benchmarks](backup/backup-benchmarks.md)
- [RFC 022 Incremental Backup Implementation Plan](backup/rfc-022-incremental-backup-plan.md)

## Point-in-time recovery

- [PITR Performance Baseline](pitr/pitr-performance.md)
- [RFC 023: Point-in-Time Recovery Implementation Plan](pitr/rfc-023-pitr-implementation-plan.md)

## Async APIs and scans

- [Async Phase 3 Measurement Plan](async/async-phase3-measurement.md)
- [Async Scan Findings](async/async-scan-findings.md)
- [Parallel Scan Findings](async/parallel-scan-findings.md)

## Focused plans and specifications

- [Reduce key cloning: design](superpowers/specs/2026-06-05-reduce-key-cloning-design.md)
- [Reduce key cloning: implementation plan](superpowers/plans/2026-06-05-reduce-key-cloning-plan.md)
