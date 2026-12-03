# RFC 030 B4 backend-verified same-host qualification

This run uses `aa43841fc4e2a6c22966dcacc3c29cceaaac8359` with an empty source
patch and a locked release build with the required `bench` feature. No
Adaptive diagnostic counters, profiling, or Hotpath tracing are enabled
during scoring.

One C4 Local SSD VM runs five counterbalanced triplets for each of ten
workloads, for 150 scored runs. The arms are V7 Parallel, V8 Worker, and V8
Adaptive. Batch64 uses five triplets each at eight and sixteen writers. The
V8 arms set both `TOYKV_WAL_V8_DATA_BACKEND` and
`--expected-v8-data-backend`. Both executables reject mismatches before
measurement. The result validator checks the effective backend reported in
JSON against the planned arm and checks that V7 reports no V8 backend.

The steady workloads use 1 KiB values and latency sampling every put or batch
commit. The phase-change workload starts with 10,000 Point1 puts, then runs a
burst. It measures the first 200 Point1 puts separately and scores the next
10,000 as recovery. For Adaptive phase changes, the verifier reads the frame
type at each 1 MiB extent boundary in the scored recovery intervals.

Absolute figures are medians across runs. Relative figures are medians of
same-triplet percentage changes. Phase recovery is the ratio of recovery
throughput to initial Point1 throughput in each run. The latency figures for
Batch16 and Batch64 describe commit latency.

## Steady writes

Each cell lists puts/s, process CPU µs/put, and P99 ms.

| Workload | V7 | V8 Worker | V8 Adaptive |
| --- | ---: | ---: | ---: |
| point1 | 6,347 / 71.53 / 0.383 | 8,640 / 52.99 / 0.333 | 12,293 / 23.02 / 0.279 |
| point2 | 12,086 / 46.40 / 0.375 | 12,401 / 44.76 / 0.455 | 12,686 / 45.57 / 0.439 |
| point4 | 22,003 / 37.87 / 0.395 | 22,064 / 38.88 / 0.495 | 21,875 / 39.15 / 0.501 |
| point8 | 35,212 / 38.62 / 0.466 | 36,573 / 42.92 / 0.690 | 36,412 / 42.92 / 0.689 |
| point16 | 47,910 / 53.54 / 0.777 | 53,337 / 53.58 / 0.774 | 53,168 / 53.99 / 0.780 |
| batch16-w16 | 262,603 / 8.13 / 2.307 | 421,113 / 7.50 / 1.064 | 420,096 / 7.50 / 1.059 |
| batch64-w8 | 520,439 / 4.58 / 1.311 | 612,535 / 4.01 / 1.380 | 611,639 / 4.06 / 1.381 |
| batch64-w16 | 619,182 / 5.06 / 2.908 | 617,681 / 4.49 / 2.670 | 620,602 / 4.49 / 2.650 |

The paired delta columns give throughput, CPU/put, and P99 in that order.

| Workload | Adaptive vs. V7 | Adaptive vs. Worker |
| --- | ---: | ---: |
| point1 | +94.07% / -67.39% / -32.87% | +43.44% / -57.20% / -16.62% |
| point2 | +3.73% / -1.78% / +19.30% | +1.74% / +2.11% / -6.42% |
| point4 | -0.89% / +6.22% / +26.28% | -0.85% / +0.92% / +3.29% |
| point8 | +3.15% / +11.53% / +48.80% | +0.17% / +0.39% / +0.98% |
| point16 | +11.56% / +1.27% / +2.42% | -0.18% / +0.77% / +0.43% |
| batch16-w16 | +59.77% / -7.83% / -54.11% | +0.32% / +0.10% / +0.19% |
| batch64-w8 | +18.01% / -11.37% / +4.37% | -0.08% / +0.29% / +0.50% |
| batch64-w16 | +0.09% / -10.50% / -8.98% | +0.01% / +0.39% / -0.68% |

## Phase change

Each arm lists recovery puts/s, recovery CPU µs/put, and throughput recovery
relative to initial Point1. The adaptive range uses the five individual runs.

| Burst | V7 | V8 Worker | V8 Adaptive | Adaptive recovery range |
| --- | ---: | ---: | ---: | ---: |
| batch64-point1 | 6,451 / 71.18 / 102.39% | 8,695 / 52.71 / 99.49% | 12,323 / 22.70 / 99.55% | 98.43%–102.38% |
| point8-point1 | 6,511 / 69.90 / 102.63% | 8,600 / 52.84 / 98.09% | 12,411 / 22.65 / 100.36% | 99.42%–101.33% |

| Adaptive phase-change run | DATA-first boundaries | FRONTIER-first boundaries | Throughput recovery |
| --- | ---: | ---: | ---: |
| batch64-point1-01-v8-adaptive | 78 | 0 | 100.49% |
| point8-point1-01-v8-adaptive | 0 | 78 | 100.20% |
| point8-point1-02-v8-adaptive | 0 | 78 | 100.59% |
| batch64-point1-02-v8-adaptive | 0 | 78 | 99.26% |
| batch64-point1-03-v8-adaptive | 0 | 78 | 98.43% |
| point8-point1-03-v8-adaptive | 78 | 0 | 100.36% |
| point8-point1-04-v8-adaptive | 78 | 0 | 99.42% |
| batch64-point1-04-v8-adaptive | 0 | 78 | 99.55% |
| batch64-point1-05-v8-adaptive | 78 | 0 | 102.38% |
| point8-point1-05-v8-adaptive | 0 | 78 | 101.33% |

## First 200 Point1 puts after the burst

These medians cover the transition window before the 10,000-put recovery
interval. Each cell lists puts/s and process CPU in µs/put.

| Preceding burst | V7 Parallel | V8 Worker | V8 Adaptive |
| --- | ---: | ---: | ---: |
| Batch64 | 6,440 / 75.46 | 7,821 / 54.58 | 6,450 / 39.47 |
| Point8 | 6,660 / 72.29 | 8,804 / 52.68 | 10,901 / 32.55 |

This window times the Point1 puts after the burst. A B5 diagnostic would
need timestamps inside the burst to attribute the preceding Solo-to-Worker
handoff, worker wakeup, and first submission.

## Acceptance decision

Keep the B4 extent fix and retain Adaptive as an explicit backend selection.
In the scored steady workloads Adaptive beat V7 on paired throughput in
seven of eight workloads. Point4 throughput was 0.89% lower. Point2, Point4,
and Point8 had higher paired P99 latency than V7 by 19.30%, 26.28%, and
48.80%, respectively.

Point1 met both absolute gates at 12,293 puts/s and 23.02 µs/put. The requested
three-arm matrix did not include a same-host SoloDirect arm. Against V8
Worker, Point2 CPU/put was +2.11%, just above the +2% gate. Point4, Point8,
Point16 and both steady Batch64 arms met the Worker throughput, CPU and P99
gates. The prior +2.78% steady Batch64/w8 CPU delta did not recur at the paired
median. The new medians were +0.29% at w8 and +0.39% at w16.

All ten Adaptive recovery intervals exceeded the 95% recovery gate. Six
were entirely FRONTIER-first at sampled boundaries, with 468 FRONTIER
boundaries in total and recovery of 98.43%–101.33%. The 10,000-put recovery
interval exceeded V7 throughput by paired medians of 92.72% after Batch64
and 90.77% after Point8. The short Batch64 burst had a separate paired
throughput delta of −22.50% against Worker and −6.92% against V7. The five Worker-relative throughput
deltas were +2.16%, −22.50%, −27.52%, −24.04%, and +12.83%. The
corresponding Adaptive CPU/put deltas were −1.27% and −17.41%. This leaves
the mixed Batch64 burst guard unresolved even though its return to Point1
recovered and both steady Batch64 arms passed against Worker.

## Verification and artifacts

All five [PR workflow checks](https://github.com/ben1009/toy-kv-engine/pull/605/checks)
passed for the measured commit. Local negative smoke runs set the actual
backend to Worker and passed Adaptive as the expected backend. Both
executables exited with a mismatch and emitted no score. A separate check
confirmed the validator rejects a V8 result with an absent backend.

The VM was a C4 standard-16 Local SSD instance in `us-central1-c`, with
Linux `7.0.0-1018-gcp` and ext4 on two NVMe Local SSDs in RAID0. V8
Adaptive's WAL metadata reports Direct DATA and FRONTIER on a buffered sync
handle.

The [per-run samples](rfc-030-v8-adaptive-b4-backend-verified-samples.tsv)
publish the measurements, commands with a normalized `DB_PATH`, source
revision, active format, effective backend, and exit code for all 150 runs.
The V8 arms used `TOYKV_WAL_V8_PROFILE=candidate` and set
`TOYKV_WAL_V8_DATA_BACKEND` to their reported backend.

The local result archive is
`bench-results/b4-backend-qualified/b4-backend-qualified.tar.gz`, SHA-256
`6f81d2c14d06caf72d11f147ce36a72cb26f63ee2d21bdccff1b4dc87163a9cb`.
All 150 plan entries have matching successful result and metadata records.
The archive includes the runner, extent-boundary evidence, source hashes
and host capture. The prior pre-fail-fast archive is retained separately.

Initial SSH banner timeouts cleared on retry before scoring. Terraform and
Compute inventory confirmed removal of the VM, boot disk, SSH rule, egress
route, subnet and VPC after archive verification.
