# V8 Worker Completion CPU reduction GCP A/B/C

The combined changes did not show a clear Point16 CPU improvement over #584.
Direct Group Retirement reduced Point16 CPU/Put by 0.60% relative to scratch
reuse alone. Point16 P99 rose 26.74% relative to #584 by paired median.

## Setup

- A: `07e84a6a` (#584 baseline).
- B: `1cfcddb2` (Reusable Worker Events).
- C: `668a303f` (Reusable Worker Events plus Direct Group Retirement).
- Same GCP C4 host with 16 vCPUs and two NVMe Local SSDs in RAID0.
- V8 Parallel, 100,000 puts per run, 1 KiB values, compaction disabled,
  1 MiB Point lookahead, and direct FRONTIER.
- Five groups of three runs per workload with varied arm order, 45 runs total.
  Detailed diagnostics were disabled.

## Scored results

Each value is the median of five within-group percent changes.

| Workload | Comparison | Throughput | CPU/Put | P99 |
| --- | --- | ---: | ---: | ---: |
| Point1 | B/A | +0.207% | −0.316% | −0.387% |
| Point1 | C/B | −0.187% | −0.063% | +22.683% |
| Point1 | C/A | −0.179% | −0.351% | −1.127% |
| Point8 | B/A | +0.521% | −0.016% | +6.441% |
| Point8 | C/B | +0.084% | +0.271% | −12.546% |
| Point8 | C/A | +0.108% | +0.028% | −9.387% |
| Point16 | B/A | +0.146% | +0.211% | −5.727% |
| Point16 | C/B | +0.319% | −0.600% | −0.252% |
| Point16 | C/A | +0.116% | −0.031% | +26.742% |

The run did not measure Completion CPU, allocation counts, or Group lookup
counts separately. Batch and V7 guardrails were outside this matrix.

## Validation and cleanup

All 45 planned runs completed with matching result and metadata files. The
remote exit record reported 45 started runs and no failure. The local archive
matched SHA-256
`d19056563ce4c6930fb10b80ce061a3e2d54b8974b4aaa8e58d5b46aa2565247`.
The VM, disk, temporary firewall, VPC, subnet and route were confirmed absent.
