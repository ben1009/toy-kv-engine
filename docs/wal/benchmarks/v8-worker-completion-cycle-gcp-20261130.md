# V8 Worker Completion Cycle GCP diagnostic and A/B, 2026-11-30

## Result

Completion cycles aggregate multiple groups at Point8 and Point16. The diagnostic
estimates that batching permit retirement could reduce GroupSlots mutex
acquisitions by about **66.9% at Point8** and **56.8% at Point16**, assuming one
mutex acquisition for each effective completion cycle. Point1 has no such
opportunity. Group slot backpressure was zero in every diagnostic run.

The unprofiled five-pair A/B showed small paired-median changes: CPU/Put was
0.22%, 0.29%, and 0.34% lower at Point1, Point8, and Point16; throughput was
1.33% lower, 0.77% higher, and 1.10% lower, respectively. These small changes
do not establish a broad performance gain for notification batching. Point16
P99 was 33.65% lower by paired median, with 3/5 pairs improving; tail latency
varied between pairs.

The cycle aggregation exceeds the proposed 30% threshold for trying Batch
GroupPermit Retirement. This is an estimate of removable lock operations, not
measured contention or an achieved CPU reduction. Keep that experiment
separate and measure it with its own A/B before claiming a performance benefit.

## Experiment

- Baseline: `4452fe31a666da3cd99be1ec875f1a3fbb50a83d`
- Candidate: `dafc801f5b3dd04bde82b39d4bfd35d17408e166` (V8 CursorDirect batched completion notification)
- Host: GCP `c4-standard-16-lssd`, `us-central1-c`, 16 vCPUs, two 375 GiB Local SSDs in RAID0.
- Workload: V8 Point1, Point8, and Point16; 100,000 puts per run; 1 KiB values; compaction disabled; direct FRONTIER; dynamic coalescing; 1 MiB sliding extent lookahead.
- Matrix: 9 candidate-only diagnostic runs (3 per workload) with completion-cycle and progress counters enabled, followed by 30 unprofiled A/B runs (five counterbalanced pairs per workload). The diagnostics were not included in the A/B scores.
- Completion counter: `TOYKV_BENCH_WAL_COMPLETION_CYCLES=1` for diagnostic runs only.
- Source patch SHA-256: `2a7e113dfa7104ef6ef214bbde9bb9e90c562500a1316e098b6fb1707d60e1e8`.
- Run validation: all 39 planned runs completed. `summary.json` reported complete with 39/39 runs; `remote-exit.json` reported `failed=false` and `runs_started=39`; all run IDs had successful results and matching metadata. The transferred archive checksum matched `077bb95d8ef03fd53e1b64915e53c0b190ec9d2394ba515cede429fa605ffc77`.
- Cleanup: the runner removed the VM and temporary firewall rule; Terraform destroyed the isolated network, subnet, and route. The final inventory confirmed the VM, disk, firewall, network, subnet, and route were absent.

## Completion diagnostics

The following are medians across the three diagnostic runs. Worker CPU is a
sampled diagnostic estimate, not the unprofiled A/B CPU/Put score. Histogram
counts are summed across all three runs in the order `0 / 1 / 2 / 3–4 / 5–8 / 9+`
finished groups per cycle.

| Workload | CQEs/cycle | Finished groups/cycle | Groups/nonempty cycle | Histogram counts | Token attempts/Put | Token accepts/Put | Sampled Worker CPU (μs/Put) | Slot waits | Estimated permit-lock savings (median) |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Point1 | 1.000 | 1.000 | 1.000 | `0 / 300000 / 0 / 0 / 0 / 0` | 1.00000 | 1.00000 | 3.654 | 0 | 0% |
| Point8 | 3.222 | 3.002 | 3.023 | `631 / 30710 / 18831 / 21077 / 21662 / 0` | 0.30795 | 0.25713 | 1.658 | 0 | 66.92%; 62,437 acquisitions per 100k-put run |
| Point16 | 2.607 | 2.276 | 2.314 | `1880 / 46952 / 27941 / 25839 / 11286 / 647` | 0.37718 | 0.21867 | 1.698 | 0 | 56.79%; 49,644 acquisitions per 100k-put run |

The estimate uses:

```text
potential lock savings = permit releases - (completion cycles - zero-group cycles)
```

It assumes every finished group owns one permit and that one batched release
would take the GroupSlots mutex once per nonempty cycle. It does not account for
mutex contention or prove that those acquisitions are on the critical path.

## Unprofiled paired A/B

Entries are paired median percentage changes for candidate versus baseline.
Negative CPU/Put and P99 changes are lower; positive throughput changes are
higher.

| Workload | CPU/Put | Throughput | P99 |
| --- | ---: | ---: | ---: |
| Point1 | −0.22% | −1.33% | +0.20% |
| Point8 | −0.29% | +0.77% | −2.99% |
| Point16 | −0.34% | −1.10% | −33.65% |

The raw result archive and checksum metadata are retained locally under the
ignored `bench-results/gcp-wal-completion-584-20261130/` directory; the archive
is not committed to the repository.
