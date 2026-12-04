# RFC 031 T1.2 — Point8 durability coalescing budget

## Method

One GCP `c4-standard-16-lssd` VM in `us-central1-c` ran all 23 Point8 workloads
on ext4 over RAID0 across two NVMe Local SSDs. Each run used a fresh database,
eight synchronous writers, 80,000 Point puts, 1 KiB values, and full API
latency sampling. V8 Worker, the B9 candidate profile, and the progress ring
were verified in each result. A single release binary used base revision
`1f3d5bde4ef05e88213d0cd22a5b82939816b6db` with a benchmark-only patch.
The patch sets the optional coalescing wait budget per opened writer. All
four scoring groups used the same binary, and the schedule rotated group
order by round.

The dynamic control kept the existing 100/400 µs rule. The fixed groups
overrode only the wait budget when that wait would otherwise be eligible.
The no-wait group skipped the optional wait and continued to persist the
already-ready contiguous prefix as one group. Its effective override was
zero and its recorded coalescing wait count was zero in every run. None of
the scoring groups enabled durability sampling.

Three independent dynamic runs enabled
`--wal-v8-durability-sample-every 128`. The initial goals were a minimum 15%
P99 improvement, at most 2% throughput loss, and no CPU/Put increase,
compared with the paired dynamic control. Tickets/sync was tracked as a
tradeoff without a numeric gate.

## Decision

Retain the dynamic 100/400 µs budget. None of the three interventions met
the Point8 goals. Disabling the wait reduced paired median P99 by 9.40%,
short of the 15% target. Throughput fell 4.86%, exceeding the 2% allowance,
and median tickets/sync fell from 7.81 to 3.69. Paired P999 increased 7.65%.
No-wait improved P99 in four of five pairs, with a 32.80% regression in
the remaining pair. Fixed 100 and fixed 50 µs raised paired median P99 by
1.15% and 0.91%, respectively. The fixed 50 µs arm also lost 3.43% throughput.

Of the 239 sampled advances, 165 used the 100 µs budget and 14 used 400 µs.
The two groups gained 4.02 and 4.43 ready tickets on average. Across both
budgets, five sampled coalescing calls lasted at least 50 µs while gaining
at most one ticket. The current wait usually grew the ready prefix in the
sampled runs. The observed wall time of the coalescing call includes progress
processing and wakeup latency. Its percentiles describe a different interval
from the configured waiting budget.

The data show a tradeoff between Point8 tail latency and sync grouping.
They do not allocate the V7/V8 P99 gap or identify a cheaper policy.
FRONTIER writes and fdatasync had sampled P99 values of 73.20 and 149.50 µs.
A follow-up should correlate those phases and prefix readiness within the
same slow operations before selecting a T2 change. Adaptive, submission
order, and frame encoding remain outside this experiment.

## Same-host Point8 results

Absolute values are run medians. Deltas are medians of within-round ratios against the dynamic control. Tickets/sync is computed from the exact commit buffer and WAL sync counts. The durability group is diagnostic.

| Group | Runs | Puts/s | CPU/Put (µs) | P50 / P99 / P999 (µs) | Tickets/sync | Coalesce wait per Put (µs) | Throughput Δ | CPU/Put Δ | P99 Δ | Tickets/sync Δ |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| dynamic | 5 | 36,928 | 43.41 | 190.2 / 702.1 / 986.2 | 7.81 | 4.75 | +0.00% | +0.00% | +0.00% | +0.00% |
| fixed-100 | 5 | 36,835 | 42.63 | 190.8 / 711.7 / 946.9 | 7.80 | 4.65 | +0.17% | -0.85% | +1.15% | -0.10% |
| fixed-50 | 5 | 35,813 | 42.73 | 193.0 / 707.9 / 923.1 | 7.48 | 4.72 | -3.43% | -1.23% | +0.91% | -4.21% |
| no-wait | 5 | 35,133 | 42.43 | 175.1 / 650.4 / 1,143.6 | 3.69 | 0.00 | -4.86% | -1.69% | -9.40% | -52.76% |
| durability | 3 | 36,631 | 43.56 | 192.3 / 717.1 / 1,032.5 | 7.81 | 4.95 | -0.70% | +1.40% | +2.03% | +0.03% |

### Per-round effects

| Group | Trial | Throughput Δ | CPU/Put Δ | P99 Δ | Tickets/sync Δ |
| --- | --- | --- | --- | --- | --- |
| fixed-100 | 1 | +2.58% | -0.61% | +0.67% | -0.10% |
| fixed-100 | 2 | -1.40% | -2.36% | +7.63% | -0.18% |
| fixed-100 | 3 | +0.77% | -0.85% | -3.44% | +0.09% |
| fixed-100 | 4 | -0.41% | -0.14% | +1.37% | -0.02% |
| fixed-100 | 5 | +0.17% | -1.70% | +1.15% | -0.15% |
| fixed-50 | 1 | -6.41% | +2.19% | +4.01% | -4.27% |
| fixed-50 | 2 | -3.43% | -2.11% | +0.91% | -4.17% |
| fixed-50 | 3 | -1.96% | -0.81% | -2.54% | -3.85% |
| fixed-50 | 4 | -4.40% | -1.23% | +0.34% | -4.86% |
| fixed-50 | 5 | -0.07% | -1.78% | +1.17% | -4.21% |
| no-wait | 1 | -8.62% | -1.69% | +32.80% | -52.21% |
| no-wait | 2 | -7.02% | -1.69% | -4.43% | -52.74% |
| no-wait | 3 | -3.71% | -1.41% | -10.72% | -53.03% |
| no-wait | 4 | -4.86% | -2.49% | -9.40% | -52.76% |
| no-wait | 5 | -3.41% | -1.85% | -11.66% | -53.08% |
| durability | 1 | +0.96% | +3.75% | +2.03% | +0.18% |
| durability | 2 | -1.23% | -0.26% | +3.02% | -0.14% |
| durability | 3 | -0.70% | +1.40% | -2.64% | +0.03% |

## Independent durability sampling

The pooled sample distribution describes the instrumented dynamic arm. Samples are selected at the existing 1-in-128 cadence. The total count and missing values are indicated for each metric. Durations are not additive percentiles.

| Trial | Completed advances | Phase samples | Dropped phase samples | No coalescing budget | 100 µs budget | 400 µs budget | Follower samples | Dropped follower samples |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 10238 | 79 | 0 | 21 | 54 | 4 | 579 | 0 |
| 2 | 10253 | 80 | 0 | 19 | 56 | 5 | 545 | 0 |
| 3 | 10248 | 80 | 0 | 20 | 55 | 5 | 527 | 0 |

### Coalescing yield by sampled budget

Long, low-yield here means a coalescing call lasting at least 50 µs with at most one additional ready ticket. Mean tickets gained and sync coverage are reported separately.

| Budget (µs) | Samples | Coalescing wall P50 / P95 / P99 (µs) | Progress wait P50 / P95 / P99 (µs) | Mean tickets gained | Zero gained | Long, low-yield | Mean tickets covered |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 165 | 43.44 / 109.11 / 178.25 | 35.52 / 97.34 / 170.16 | 4.02 | 2/165 | 5/165 | 7.81 |
| 400 | 14 | 51.05 / 125.62 / 125.62 | 39.02 / 107.69 / 107.69 | 4.43 | 0/14 | 0/14 | 8.00 |

### Durability and follower timings

| Metric | Present / eligible | P50 / P95 / P99 (µs) |
| --- | --- | --- |
| FRONTIER write | 239/239 | 33.33 / 54.55 / 73.20 |
| fdatasync | 239/239 | 1.24 / 118.65 / 149.50 |
| FRONTIER lock wait | 239/239 | 0.94 / 1.32 / 1.95 |
| Follower notify to resume | 1651/1651 | 20.64 / 45.54 / 53.95 |

## Verification

Archive SHA-256 `bb735035d0689c509a2953d52088d7719447f0c8c9ca2188e5838dff083f1ed9`. Benchmark patch SHA-256 `3ebe5367e19d25eb37a53b3165160a017e11f6c85f17a7039b40ec40382f612e`.
Local verification checked the archive checksum, schedule, effective
configuration, and result and metadata pair for all 23 runs. The isolated
patch is retained with the archive.
Cloud inventory confirmed removal of the VM, boot disk, SSH rule, egress
route, subnet, and VPC.
