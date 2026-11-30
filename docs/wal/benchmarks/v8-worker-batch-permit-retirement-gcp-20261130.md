# V8 worker group permit retirement GCP A/B

PR #585 met both retirement lock targets. CPU per Put increased and throughput
decreased at every Point writer count by paired median. The results do not
support retaining batch permit retirement. Evaluate inline Worker Events
separately against the merged #584 baseline.

## Setup

- Baseline: `07e84a6ab403320b9907699c138684c2ca71a789`.
- Candidate: `9d948533ad84af61771acfd93f221ce8684602dc`.
- Same-host GCP `c4-standard-16-lssd` in `us-central1-c`, with two NVMe
  Local SSDs in RAID0. Both arms used V8 Parallel and direct FRONTIER.
- Each run used 100,000 puts and 1 KiB values with compaction disabled.
  Point runs used 1 MiB sliding extent lookahead.
- 50 scored runs with diagnostics disabled, five counterbalanced pairs per
  workload. Nine separate candidate diagnostics, three per Point workload,
  enabled completion and progress counters and sampled worker CPU.
- Source diff SHA-256: `4a64750985c70676c9045d0d84949846d31a91cf48f614938e6e94de3cabb272`.

## Scored results

Percent changes are medians of five paired Candidate/Baseline ratios.

| Workload | Throughput | CPU/Put | P99 |
| --- | ---: | ---: | ---: |
| Point1 | −1.24% | +0.59% | +9.72% |
| Point8 | −0.61% | +0.41% | +10.15% |
| Point16 | −0.14% | +1.11% | −2.17% |
| Batch16, 16 writers | −1.35% | −0.24% | +7.82% |
| Batch64, 16 writers | −0.28% | −0.64% | −1.71% |

Point16 throughput improved in two of five pairs. The arm medians were
51,795 and 51,916 Put/s and 60.848 and 61.195 μs CPU/Put, respectively.

## Diagnostics

| Workload | Retirement lock reduction | Sampled completion CPU (μs/Put) |
| --- | ---: | ---: |
| Point1 | 0.00% | 3.616 |
| Point8 | 66.62% | 1.720 |
| Point16 | 57.56% | 1.610 |

Retirement lock reduction uses actual Candidate lock acquisitions relative to
one acquisition per retired permit under Baseline behavior. Values are medians
of three diagnostic runs. The Point8 and Point16 targets were 60% and 50%.
This run did not collect Baseline completion CPU samples, so the 10% Point16
completion CPU improvement target remains unverified.

## Validation and cleanup

The summary reported 59 of 59 planned runs completed. The remote exit record
reported 59 started runs and no failure. Each planned run had a successful
result and matching metadata. The retained archive matched SHA-256
`6037aceec33e1bdf4c1d09cbd66fcb5af05f416519f858d75546bf3ca97266fc`.
The VM, boot disk, temporary firewall rule, VPC, subnet and route were all
confirmed absent after cleanup.
