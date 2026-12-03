# RFC 030 B5 Adaptive Batch64 burst length qualification

Adaptive reproduced the shortest-burst regression at **−25.34%** against Worker with four Batch64 calls per writer. The paired medians were **+2.63%** at 50 calls and **+2.16%** at 256 calls. The 50-call B4 workload showed a −22.50% paired median in B4, −5.00% in the first B5 trial, and +2.63% in this retest. Its retest pairs ranged from −26.67% to +30.71%.

## Method

- Tested commit `879e0b65b6cad1a17c447448ab15d2d7d731dcef` with an empty source patch. Used a release build with the `bench` feature and Adaptive diagnostic counters disabled.
- Ran all 60 tests on one GCP `c4-standard-16-lssd` VM in `us-central1-c`, with two NVMe Local SSDs in RAID0 and ext4 mounted with `rw,noatime,stripe=256`.
- Started each run with a fresh database and 10,000 synchronous Point1 puts. Eight writers then issued 4, 50, or 256 Batch64 calls each to distinct keys with 1 KiB values. The final Point1 phase comprised 200 transition puts and 10,000 recovery puts.
- Repeated each Worker/Adaptive pair ten times per length and alternated backend order. Both arms used the candidate V8 profile and B4's 1 GiB WAL segment and 5 GiB unarchived and source spool budgets. Each invocation explicitly set the backend and passed its expected value to `phase-change-bench`.
- Prepared threads and write requests before the initial Point1 phase. Burst wall time runs from start gate release to the final writer completion. Thread setup and join have separate timings. Every result confirmed the effective backend, constant WAL file count, and zero SST files.

## Burst results

The throughput columns are per-arm medians in puts/s. Changes and time deltas are medians of within-pair comparisons. First completion is the earliest completed Batch64 call across the eight writers, measured from start gate release.

| Calls/writer | Worker puts/s | Adaptive puts/s | Paired throughput change | Paired range | Burst wall delta | First completion delta |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 365,173 | 278,335 | −25.34% | −38.42% to +32.02% | +1.69 ms | +0.42 ms |
| 50 | 372,694 | 363,130 | +2.63% | −26.67% to +30.71% | −2.00 ms | +0.36 ms |
| 256 | 527,550 | 547,479 | +2.16% | −5.06% to +9.44% | −5.17 ms | +0.19 ms |

Median Point1-to-release gaps were 2.45–2.92 µs across all cells. Median release-to-first-API times were 14.96–17.48 µs. Adaptive completed the first batch later at every length, while the shortest burst's total time increased by more than the observed first-completion delta. The data leave lazy Worker initialization, cursor rebase, and early queue/I/O costs unresolved.

## Return to Point1

| Calls/writer | First 200 puts/s, Worker / Adaptive | Paired change | Adaptive first 200 vs own initial Point1 | Adaptive 10,000-put recovery, median / minimum |
|---:|---:|---:|---:|---:|
| 4 | 4,105 / 3,880 | +8.10% | 33.78% | 103.58% / 94.00% |
| 50 | 4,047 / 4,700 | +12.69% | 41.71% | 103.98% / 92.34% |
| 256 | 4,524 / 7,192 | +43.67% | 66.27% | 108.68% / 93.33% |

Adaptive's initial Point1 throughput medians were 11,298, 11,718, and 11,119 puts/s. All three missed 12,000 puts/s, while CPU/put medians of 21.89, 21.78, and 22.01 µs met the 25 µs limit. The 10,000-put recovery reached 95% in 27 of 30 Adaptive runs. The four-call burst missed the −5% burst guardrail. Steady-state Batch64 is outside this experiment's scope.

## Verification

The retained local `b5-gates-qualification.tar.gz` has SHA-256
`bde13c5335aaf4ba605d3daafb7522e9f339c4066a12f1841daa0cfcbea40c57`.
The archive contains the run plan, source checksum manifest, runner, host metadata,
and 60 result/metadata pairs. The archive checksum, effective backends, and
planned/completed counts were verified before teardown. Cloud inventory confirmed
removal of the VM, boot disk, temporary SSH rule, egress route, subnet, and VPC.
