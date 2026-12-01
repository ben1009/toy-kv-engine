# V8 durability follower waiter reuse GCP A/B, 2026-12-01

## Result

Thread-local `Condvar` reuse removed almost all waiter allocations, but the measured CPU reductions were below the predeclared targets. Point8 improved CPU/Put by 1.76% against a 3% target; Point16 improved by 1.01% against a 2% target. Point16 throughput was 0.51% lower by paired median, and neither workload showed a consistent P99 improvement. These results demonstrate allocation reuse, but do not establish a broad end-to-end performance gain. The wakeup protocol and `BTreeMap` registry were unchanged. Stage B was not tested.

## Experiment

- Scored baseline: `f7344289bbf607ec6a7a9fcdc6db7af49de2df7f`.
- Candidate: `059ea415dfb605749c061eeee017ba1f9ea4319b`.
- Diagnostic baseline: `f7344289bbf607ec6a7a9fcdc6db7af49de2df7f` with the instrumentation-only timing-boundary patch `ffd69bd9afdc054758941ff2cac893e30de682ee6de87a91370905a70141c402`. The patch makes the baseline drop the waiter at the same point as the candidate lease before ending the CPU sample. The scored baseline had no patch.
- Host: GCP `c4-standard-16-lssd`, `us-central1-c`, 16 vCPUs. Preflight and VM configuration reported two bundled NVMe Local SSDs, 750 GiB total, in RAID0 mounted at `/mnt/test-ssd`.
- Workload: V8 PITR, Parallel WAL I/O, direct FRONTIER, the same V8 Candidate runtime profile in both arms, sliding Point extent lookahead of 1 MiB, 100,000 puts, 1 KiB values, compaction disabled, latency sampled every 100 operations.
- Matrix: 20 scored runs, five paired repetitions each for Point8 and Point16; 12 separate diagnostic runs, three paired repetitions per workload. Diagnostic probes were not enabled in scored runs.
- Formal binary SHA-256: Baseline `451aa205189e18484041b9680be8cd285a584461a17132ead61227421ad47541`; Candidate `e5fd6c148853c323be5d88d0fd5f39c8958d45b2bbaef4665654575d28871696`.
- Diagnostic baseline binary SHA-256: `735b13df7d99a41c2ddaf29840f89cee18782c9011aabbf9adf168632f03d40e`. The diagnostic Candidate used the scored Candidate binary.

## Scored results

Arm values are medians across five runs. Paired changes are medians of the five matched Candidate/Baseline ratios. CPU/Put and P99 are better when lower; throughput is better when higher.

| Workload | CPU/Put arm medians (μs) | Throughput arm medians (Put/s) | P99 arm medians (ms) |
| --- | ---: | ---: | ---: |
| Point8 | 42.185 → 41.468 | 35,384 → 36,184 | 0.831 → 0.830 |
| Point16 | 53.248 → 52.754 | 53,604 → 53,803 | 0.809 → 0.994 |

| Workload | Paired CPU/Put change | Paired throughput change | Paired P99 change |
| --- | ---: | ---: | ---: |
| Point8 | −1.76% (Candidate wins 4/5) | +0.64% (3/5) | +0.37% (2/5 favorable) |
| Point16 | −1.01% (Candidate wins 4/5) | −0.51% (2/5 favorable) | +3.36% (2/5 favorable) |

The predeclared CPU targets were at least 3% lower CPU/Put for Point8 and at least 2% for Point16. Neither target was met. Point16 P99 varied substantially: the arm medians were 0.809 and 0.994 ms, while the median paired ratio change was +3.36%. This difference is possible because the arm medians and paired ratios are calculated separately; the raw per-pair distribution is retained in the archive. The paired results show no consistent P99 improvement.

## Waiter diagnostics

Values below are medians across three diagnostic runs per arm. Follower wait CPU is estimated as the mean sampled wait CPU multiplied by follower entries and divided by puts. Rewait and occupancy describe the existing wakeup path; occupancy is registration-event weighted, not time weighted.

| Workload | Waiter allocations per run, baseline → Candidate | Candidate reuse rate | Follower wait CPU (μs/Put), baseline → Candidate | Rewait ratio, baseline → Candidate | Mean registration occupancy, baseline → Candidate |
| --- | ---: | ---: | ---: | ---: | ---: |
| Point8 | 87,808 → 8 | 99.991% | 5.373 → 5.271 (−1.91%) | 0.214% → 0.212% | 4.081 → 4.076 |
| Point16 | 95,863 → 16 | 99.983% | 9.052 → 8.813 (−2.57%) | 3.698% → 3.640% | 10.274 → 10.278 |

Each diagnostic run sampled every 64 acquisitions. All 12 diagnostic runs passed the acquire, wait-return, terminal-outcome, and waiter-allocation counter identities. Entry CPU samples and time were nonzero, and no diagnostic samples were dropped. Rewait ratios changed little, as expected for a change limited to waiter lifetime management. Diagnostic Process CPU changed by +1.63% at Point8 and −0.76% at Point16; these instrumented runs are not the scored CPU result.

## Validation and cleanup

The transferred archive was 13,476,594 bytes and matched SHA-256 `3cab1d37af81b81e2c1aff17355aa2bfdd7c6601f40fd4bddcb3f299a6c5c043`. `summary.json` reported `complete=true` with 32/32 runs; `remote-exit.json` reported `failed=false` and 32 started runs. All planned run IDs had successful 100,000-put results and metadata matching the plan, source commit, and binary SHA-256. The raw archive and checksum are retained locally and are not committed.

After verification, the VM, auto-delete boot disk, temporary SSH firewall rule, isolated VPC, subnet, and route were confirmed absent. The temporary SSH rule had been refreshed from the stale source `/32` to the current source `/32` before download; the firewall audit passed and the rule was removed during teardown.

## Stage B three-way comparison

A separate same-host GCP run compared A (`f7344289`, original BTreeMap),
B (`059ea415`, TLS waiter reuse), and C (`93ba190a`, TLS reuse with sorted
SmallVec). Point8 and Point16 each ran five matched triplets with rotated arm
order. Each of the 30 scored runs used 100,000 puts, 1 KiB values, direct
FRONTIER, 1 MiB extent lookahead, and disabled compaction and diagnostics.
WAL I/O was stable and Cursor Direct was enabled at both boundaries of every run.

Changes are medians of the five matched ratios for each comparison.

| Workload | Comparison | CPU/Put | Throughput | P99 |
| --- | --- | ---: | ---: | ---: |
| Point8 | B/A | −0.99% | −0.32% | −0.87% |
| Point8 | C/B | +0.35% | −1.10% | +1.65% |
| Point8 | C/A | −0.22% | +0.19% | +0.74% |
| Point16 | B/A | +0.07% | +0.03% | −0.50% |
| Point16 | C/B | −2.36% | +0.66% | +19.06% |
| Point16 | C/A | −2.03% | +1.10% | +20.51% |

Point16 CPU/Put medians were 53.45, 53.57, and 52.21 μs for A, B, and C.
C lowered CPU in all five Point16 pairs against both baselines. Its P99
improved in only two pairs against each baseline. Point8 showed little
CPU movement and no consistent gain. This scoring matrix did not measure
the registry spill rate.

The archive matched SHA-256
`50b6f21da749dae12c5451d70577e62d2092cdfa9b42cda437dcfa469c172d00`.
All 30 planned results matched their source and binary metadata and the
remote exit record reported success. The VM, boot disk, SSH rule, VPC,
subnet, and route were confirmed absent after cleanup.

## Initial million-put attempt blocked during setup

The planned five AB/BA pairs used one million puts per arm, 16 writers, 1 KiB values, and full latency sampling. Both binaries built. The first baseline exited during PITR setup because the harness budgets 8,192,016,384 bytes for one WAL segment, above the 1 GiB engine limit. The previous run kept each workload within one segment to exclude rotation and archival from scoring.

The archive checksum passed. The run manifest reported zero of ten completed runs, so this attempt did not evaluate the CPU and latency gates. The follow-up below uses 130,000 puts per run to stay within the single-segment limit.

## Final Stage B Point16 qualification

Five same-host pairs in AB, BA, AB, BA, AB order compared A (`f7344289`) and B (`93ba190a`). Each arm ran 130,000 successful puts with 16 writers, 1 KiB values, its own fresh database, and full latency sampling. The C4 host used ext4 on RAID0 across two bundled NVMe Local SSDs. WAL settings matched the three-way run. Profiling and detailed diagnostics were disabled. Both benchmark binaries applied the same output-only change to compute P99.9 and P99.99 from the existing sorted latency samples.

### Per-run measurements

| Pair | Arm | Put/s | CPU μs/Put | User μs/Put | System μs/Put | P50 ms | P95 ms | P99 ms | P99.9 ms | P99.99 ms | Max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | A | 52,660.1021 | 54.6132 | 34.5420 | 20.0712 | 0.2582 | 0.5881 | 0.7987 | 1.2695 | 7.8642 | 13.1428 |
| 1 | B | 53,535.9538 | 53.2814 | 33.6760 | 19.6055 | 0.2547 | 0.5770 | 0.7965 | 1.1775 | 7.5493 | 7.6922 |
| 2 | B | 53,450.2172 | 53.1345 | 34.5078 | 18.6266 | 0.2554 | 0.5755 | 0.7867 | 1.1756 | 12.5660 | 12.8423 |
| 2 | A | 52,651.7419 | 54.2362 | 34.8229 | 19.4132 | 0.2603 | 0.5739 | 0.7724 | 1.1666 | 7.5567 | 12.5053 |
| 3 | A | 52,684.3704 | 54.0400 | 33.7932 | 20.2469 | 0.2595 | 0.5794 | 0.7919 | 1.1326 | 12.7342 | 12.7463 |
| 3 | B | 53,292.9513 | 53.9226 | 33.6596 | 20.2630 | 0.2564 | 0.5745 | 0.7786 | 1.1449 | 7.7200 | 12.9131 |
| 4 | B | 53,199.6784 | 53.2569 | 33.6120 | 19.6449 | 0.2579 | 0.5695 | 0.7863 | 1.1614 | 7.5675 | 12.7440 |
| 4 | A | 52,960.4025 | 54.7891 | 34.3117 | 20.4774 | 0.2575 | 0.5892 | 0.7983 | 1.1554 | 12.8949 | 13.1017 |
| 5 | A | 52,967.7311 | 54.2676 | 34.8828 | 19.3848 | 0.2583 | 0.5795 | 0.7876 | 1.1100 | 8.1589 | 13.4365 |
| 5 | B | 45,193.8567 | 53.0479 | 33.0130 | 20.0350 | 0.2599 | 0.7018 | 2.3816 | 4.8268 | 7.7854 | 12.8258 |

### Paired changes

Each cell is the percentage change from A to B within the pair. The median column uses those five changes. Higher throughput and lower CPU and latency count as wins.

| Metric | Pair 1 | Pair 2 | Pair 3 | Pair 4 | Pair 5 | Median | B wins | Gate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Put/s | +1.66% | +1.52% | +1.16% | +0.45% | -14.68% | +1.16% | 4/5 | ≥ −1%: Pass |
| CPU μs/Put | -2.44% | -2.03% | -0.22% | -2.80% | -2.25% | -2.25% | 5/5 | ≤ −2% and ≥ 4/5 wins: Pass |
| User μs/Put | -2.51% | -0.90% | -0.40% | -2.04% | -5.36% | -2.04% | 5/5 | — |
| System μs/Put | -2.32% | -4.05% | +0.08% | -4.07% | +3.35% | -2.32% | 3/5 | — |
| P50 ms | -1.35% | -1.90% | -1.16% | +0.13% | +0.61% | -1.16% | 3/5 | — |
| P95 ms | -1.88% | +0.28% | -0.85% | -3.34% | +21.11% | -0.85% | 3/5 | — |
| P99 ms | -0.28% | +1.85% | -1.68% | -1.50% | +202.37% | -0.28% | 3/5 | ≤ +5%: Pass |
| P99.9 ms | -7.25% | +0.77% | +1.09% | +0.53% | +334.86% | +0.77% | 1/5 | ≤ +10%: Pass |
| P99.99 ms | -4.00% | +66.29% | -39.38% | -41.31% | -4.58% | -4.58% | 4/5 | — |
| Max ms | -41.47% | +2.69% | +1.31% | -2.73% | -4.54% | -2.73% | 3/5 | — |

All four median gates passed. Pair 5 still showed a 202.37% P99 increase and a 14.68% throughput drop. Under the latency variability rule, hold acceptance pending an equal-throughput comparison.

### Provenance and cleanup

All 10 runs had matching source and binary metadata, stable WAL I/O, Cursor Direct at both run boundaries, and exactly 130,000 successful puts and latency samples each. Archive SHA-256 is `98a9b3cb85685093bfa4fa1528c312a238c6d7f0c52b8ce82f8ecee4289f6674`. The archive and checksum remain local.
- `baseline` binary SHA-256 `938a07591b69a6fcbadfec8c178a93d1065a58ecdd5c84a256eb65c416d1201e`. Benchmark patch SHA-256 `cd9332011f56fc5c7bcbf036ce76b67ef3348c9a38529fe38ecde47f0e1af6c3`.
- `stage_b` binary SHA-256 `2bc62cc5ef8d3ace276a324b8bf6e917e23704841112f721ab828f3c4bee0469`. Benchmark patch SHA-256 `6999728b23bc6be5916cc4ec4139a32a3c8e4b205195055df3cff56fc9d49df7`.

The VM, boot disk, firewall rule, VPC, subnet, and route were confirmed absent after cleanup.

## Point16 at 48,000 scheduled puts/s

Five same-host pairs in AB, BA, AB, BA, AB order compared `f7344289` (A) and `93ba190a` (B). Each run used 130,000 puts, 16 writers, 1 KiB values, a fresh database, and full latency sampling. The WAL used direct FRONTIER and Cursor Direct on the same C4 ext4 RAID0 configuration. Both binaries used the existing pacer plus identical benchmark instrumentation for the last dispatch timestamp and higher percentiles.

Dispatch rate is successful puts divided by elapsed time from the pacing origin to the last observed Put start. Achieved rate uses elapsed time through completion. End-to-end latency starts at the scheduled arrival. Service latency starts at actual dispatch. Lag measures the difference between those starts. The existing pacer busy-spins near scheduled arrivals, so the paced test is treated as a latency comparison.

| Pair | Arm | Dispatch Put/s | Achieved Put/s | E2E P99 ms | E2E P99.9 ms | Service P99 ms | Service P99.9 ms | Lag P99 ms | Lag P99.9 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | A | 48000.368 | 47962.568 | 11.909 | 14.703 | 0.724 | 1.058 | 11.576 | 14.370 |
| 1 | B | 48000.368 | 47959.275 | 23.554 | 26.090 | 0.751 | 1.819 | 23.222 | 25.757 |
| 2 | B | 47985.508 | 47948.145 | 9.035 | 12.903 | 0.787 | 1.174 | 8.702 | 12.570 |
| 2 | A | 47999.298 | 47961.052 | 12.482 | 14.644 | 0.731 | 1.100 | 12.149 | 14.311 |
| 3 | A | 47999.885 | 47961.965 | 13.896 | 15.245 | 0.759 | 1.580 | 13.562 | 14.912 |
| 3 | B | 47982.535 | 47946.336 | 10.064 | 13.341 | 0.734 | 1.109 | 9.731 | 13.008 |
| 4 | B | 48000.367 | 47963.656 | 11.782 | 13.550 | 0.713 | 1.086 | 11.449 | 13.217 |
| 4 | A | 47989.571 | 47958.559 | 10.856 | 14.133 | 0.731 | 1.078 | 10.523 | 13.800 |
| 5 | A | 48000.368 | 47963.967 | 9.405 | 12.595 | 0.730 | 1.067 | 9.072 | 12.261 |
| 5 | B | 48000.368 | 47963.538 | 9.039 | 12.995 | 0.739 | 1.181 | 8.706 | 12.662 |

Load validation requires dispatch and achieved rates within 1% of target in each run and the achieved rates within 1% between arms in each pair. All runs met the rate criteria.

| Metric | Pair 1 | Pair 2 | Pair 3 | Pair 4 | Pair 5 | Paired median | B improves |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Dispatch rate | +0.00% | -0.03% | -0.04% | +0.02% | -0.00% | -0.00% | — |
| Achieved rate | -0.01% | -0.03% | -0.03% | +0.01% | -0.00% | -0.01% | — |
| E2E P99 | +97.78% | -27.62% | -27.57% | +8.53% | -3.89% | -3.89% | 3/5 |
| E2E P99.9 | +77.45% | -11.89% | -12.49% | -4.13% | +3.18% | -4.13% | 3/5 |
| Service P99 | +3.72% | +7.72% | -3.33% | -2.44% | +1.17% | +1.17% | 2/5 |
| Service P99.9 | +71.98% | +6.72% | -29.82% | +0.78% | +10.68% | +6.72% | 1/5 |
| Lag P99 | +100.60% | -28.37% | -28.25% | +8.80% | -4.03% | -4.03% | 3/5 |
| Lag P99.9 | +79.25% | -12.17% | -12.77% | -4.23% | +3.27% | -4.23% | 3/5 |

Both end-to-end median latency limits passed. Pair 1 still showed a 97.78% increase in end-to-end P99 and a 71.98% increase in service P99.9. The absolute P99 gap coincided mostly with increased dispatch lag. The existing pacer competes for CPU and this comparison cannot attribute the spike to the registry or to host scheduling alone. The earlier unpaced pair 5 remains in the record.

Archive SHA-256 `de86f29d164b91b70de0afafd3ed25f9662c7b47a9b78bea6ec7d2311aa4abcb`. The archive contains the harness patches, their checksums, binary identities, and all ten raw results. The VM, boot disk, VPC, subnet, firewall rule, and route were confirmed absent after cleanup.

## Final workload guardrails

Five counterbalanced pairs per workload compared f7344289 and 93ba190a on the same C4 Local SSD host using fresh databases, 100,000 successful puts per run, 1 KiB values, direct FRONTIER, and Cursor Direct. Latency sampling covered every Put or write_batch call. The Point32 spill capture ran separately with diagnostics enabled. The acceptance limits on paired medians were CPU/Put +2%, throughput −2%, and P99 +5%.

Archive SHA-256 `e343e7fad82191895aa8a122f5161d096a2580d05edc43da5bb2f1d4c504cb32`. The archive contains 51 verified result and metadata pairs.

Point32 spill: 99919/99935 registrations (99.98%).

| Workload | Pair | CPU/Put | Throughput | P99 |
|---|---|---:|---:|---:|
| Point1 | 1 | +0.65% | +0.61% | -8.46% |
| Point1 | 2 | +1.71% | +0.20% | -22.86% |
| Point1 | 3 | +2.26% | -2.39% | -2.99% |
| Point1 | 4 | +1.94% | -3.82% | -13.68% |
| Point1 | 5 | +1.44% | -0.87% | +28.48% |
| Point1 | Median (pass) | +1.71% | -0.87% | -8.46% |
| Point8 | 1 | -3.45% | +0.47% | -2.13% |
| Point8 | 2 | +1.34% | -0.03% | +2.50% |
| Point8 | 3 | -0.48% | -1.82% | -3.29% |
| Point8 | 4 | +0.17% | -1.66% | -1.50% |
| Point8 | 5 | +0.35% | -1.57% | -0.63% |
| Point8 | Median (pass) | +0.17% | -1.57% | -1.50% |
| Point32 | 1 | +0.10% | -2.23% | +3.29% |
| Point32 | 2 | -0.19% | -1.89% | +3.09% |
| Point32 | 3 | -0.64% | -0.72% | +1.69% |
| Point32 | 4 | -0.04% | -0.26% | -2.00% |
| Point32 | 5 | +0.25% | -0.97% | +3.78% |
| Point32 | Median (pass) | -0.04% | -0.97% | +3.09% |
| Batch16/w16 | 1 | +0.47% | -0.59% | -3.98% |
| Batch16/w16 | 2 | -0.58% | -0.19% | -0.95% |
| Batch16/w16 | 3 | -1.86% | +1.93% | -9.10% |
| Batch16/w16 | 4 | +0.10% | +2.83% | -9.87% |
| Batch16/w16 | 5 | +0.85% | +2.69% | -9.32% |
| Batch16/w16 | Median (pass) | +0.10% | +1.93% | -9.10% |
| Batch64/w16 | 1 | -1.59% | +0.02% | +9.13% |
| Batch64/w16 | 2 | -2.38% | +0.27% | -16.20% |
| Batch64/w16 | 3 | +1.56% | -0.18% | -0.29% |
| Batch64/w16 | 4 | -0.34% | -0.31% | -6.26% |
| Batch64/w16 | 5 | +0.78% | +0.25% | -11.77% |
| Batch64/w16 | Median (pass) | -0.34% | +0.02% | -6.26% |

Median gates passed: True

All median gates passed. Point1 CPU/Put rose in all five pairs, throughput fell more than 2% in two pairs, and P99 rose 28.48% in pair 5. Point32 throughput fell 2.23% in pair 1. Batch64 P99 rose 9.13% in pair 1. These pairs remain in the table. The Point1 results warrant review before merging.

After archive verification, inventory checks confirmed the VM, boot disk, VPC, subnet, route, and firewall rule were absent.
