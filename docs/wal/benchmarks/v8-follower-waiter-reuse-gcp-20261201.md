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
