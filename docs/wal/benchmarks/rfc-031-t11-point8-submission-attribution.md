# RFC 031 T1.1 — Point8 submission and frame preparation

## Method

T1.1 ran 24 Point8 workloads on one GCP `c4-standard-16-lssd` host in
`us-central1-c`, with ext4 on RAID0 across two NVMe Local SSDs. All runs used
V8 Worker, the B9 candidate profile, 80,000 synchronous puts, eight writers,
and 1 KiB values. Each used a fresh database and sampled every API latency.
The release binary came from the same source revision as T1
(`1f3d5bde4ef05e88213d0cd22a5b82939816b6db`) with an empty source patch.
The schedule rotated variant order across rounds. The contemporaneous
ring-enabled baseline ran in all five rounds.

The three uninstrumented ring-disabled runs supply the requested T1
calibration and serve as the matched control for the three HOL runs in T1.1.
The original 34-run T1 archive was retained. Its Completion runs occurred on
a separate host, so subtracting their throughput delta from the T1.1 ring
effect would confound the configuration change with host differences.

- The existing HOL probe explicitly rejects a progress ring. It was enabled
  only in the ring-disabled diagnostic arm. HOL episodes from these runs
  describe the ring-disabled path.
- Mutex sampling remained ring-enabled and used one sample per 128
  acquisitions. The five exposed lock sites do not include the submission
  mutex. The original T1 ring-enabled CPU samples show a median per-run
  submission lock CPU wait P99 of 5.01 µs and hold P99 of 20.75 µs.
  They measure thread CPU, leaving time spent parked unknown.
- `TOYKV_BENCH_V8_DATA_SUBMIT_ORDER=ready` and
  `TOYKV_BENCH_V8_POINT_DIRECT_FRAME=1` ran as separate arms with the progress
  ring enabled and diagnostics disabled. Ready-order changes the DATA submission and
  grouping path, so its performance includes effects beyond waiting for the
  next ticket. Its output declares ready ordering and records zero ordered
  singleton submissions. Direct frame uses ticket-prefix ordering and
  records 80,000 encoded direct frames per run.

## Decision

Keep both experimental paths out of T2 for now. With the ring enabled,
ready-order increased P99 by 2.78% and direct Point frame increased it by
1.36%, using paired medians. Each improved P99 in one of five rounds.
Direct frame produced a small CPU benefit (−0.92%) and throughput gain
(+1.39%), with no corresponding tail improvement. These are Point8
diagnostics against V8 Worker and do not qualify a production change.

Disabling the ring cost 2.41% throughput and 6.06% CPU/Put and increased P99
5.44%. The ring-disabled HOL probe observed 4,883–5,271 episodes per run,
with 6.35–6.77 µs mean episode duration and 0.60–0.63 µs aggregate successor
wait per Put. That run-wide average cannot establish what happened to the
slowest puts. The ring-enabled mutex samples showed median per-run wait P99 at or below
4.1 µs for each exposed site, with submission mutex wall time outside
their coverage.

The remaining attribution target is the ring-enabled interval from DATA
completion through durable-prefix advance and FRONTIER persistence. Existing
durability sampling can separate the driver and coalescing phases in a
focused follow-up before a production change is selected.

## Same-host results

Absolute values are medians across runs. The deltas are medians of within-round ratios. HOL compares with the corresponding ring-disabled runs. The other arms compare with the ring-enabled baseline.

| Group | Runs | Puts/s | CPU/Put (µs) | P50 / P99 / P999 (µs) | Throughput Δ | CPU/Put Δ | P99 Δ |
| --- | --- | --- | --- | --- | --- | --- | --- |
| baseline | 5 | 36,976 | 42.59 | 191.0 / 702.3 / 925.9 | +0.00% | +0.00% | +0.00% |
| hol | 3 | 35,174 | 47.40 | 202.5 / 749.9 / 1,027.7 | -3.08% | +4.86% | -0.75% |
| mutex | 3 | 37,147 | 43.09 | 190.3 / 705.4 / 933.5 | +1.05% | +0.75% | +0.44% |
| ring-disabled | 3 | 36,002 | 45.18 | 195.8 / 740.5 / 1,176.0 | -2.41% | +6.06% | +5.44% |
| ready-order | 5 | 37,350 | 43.05 | 188.0 / 721.8 / 1,071.4 | +0.13% | +1.08% | +2.78% |
| direct-frame | 5 | 37,404 | 42.47 | 188.0 / 707.0 / 994.0 | +1.39% | -0.92% | +1.36% |

### Per-round effects

| Group | Trial | Throughput Δ | CPU/Put Δ | P99 Δ |
| --- | --- | --- | --- | --- |
| direct-frame | 1 | +0.97% | -0.92% | +1.36% |
| direct-frame | 2 | +3.50% | -1.58% | +4.68% |
| direct-frame | 3 | +1.71% | -0.88% | +3.18% |
| direct-frame | 4 | -1.53% | +1.91% | -4.01% |
| direct-frame | 5 | +1.39% | -1.54% | +0.25% |
| hol | 1 | -8.33% | +5.03% | +4.64% |
| hol | 2 | -3.08% | +4.86% | -0.75% |
| hol | 3 | -1.39% | +4.76% | -2.81% |
| mutex | 1 | +1.05% | +1.17% | -0.74% |
| mutex | 2 | +1.89% | +0.75% | +0.44% |
| mutex | 3 | -0.10% | -0.22% | +2.52% |
| ready-order | 1 | -0.43% | +0.01% | +8.21% |
| ready-order | 2 | +2.48% | +1.43% | +2.78% |
| ready-order | 3 | +0.13% | +1.08% | +7.39% |
| ready-order | 4 | +0.10% | +2.24% | -2.43% |
| ready-order | 5 | +0.61% | -1.85% | +0.75% |
| ring-disabled | 1 | -2.63% | +6.07% | +4.26% |
| ring-disabled | 2 | -0.45% | +4.77% | +5.44% |
| ring-disabled | 3 | -2.41% | +6.06% | +12.01% |

## Ring-disabled DATA submission HOL

The counters describe an episode during which the next ordered ticket is absent while successors are pending. Successor wait is the time integral of the number of blocked tickets, so it can exceed episode wall time. Interpreting total successor wait per Put gives a run-wide average and does not identify a P99 contribution.

| Trial | Episodes | Mean episode wall (µs) | Successor wait per Put (µs) | Maximum blocked successors |
| --- | --- | --- | --- | --- |
| 1 | 5271 | 6.53 | 0.629 | 7 |
| 2 | 4883 | 6.77 | 0.628 | 6 |
| 3 | 5110 | 6.35 | 0.603 | 7 |

## Ring-enabled mutex sampling

At 1-in-128 sampling, the tracker covers the five sites below. It has no submission-mutex wall-time series. Histogram estimates are rounded to bucket boundaries.

| Lock site | Median samples/run | Median wait P50 / P99 (µs) | Median hold P50 / P99 (µs) |
| --- | --- | --- | --- |
| resource_ledger | 1946 | 0.1 / 0.5 | 0.5 / 2.0 |
| reservation_owner | 1946 | 0.1 / 1.0 | 1.0 / 4.1 |
| v8_extent_state | 3383 | 0.1 / 1.0 | 0.1 / 2.0 |
| v8_extent_preparation | 631 | 0.1 / 0.5 | 0.1 / 1.0 |
| mvcc_publication | 1117 | 0.1 / 4.1 | 0.5 / 16.4 |

## Experimental path checks

| Group | Trial | Ring | Submit order | Ordered singleton submissions | Direct Point frames encoded |
| --- | --- | --- | --- | --- | --- |
| baseline | 1 | enabled | ticket_prefix | 70609 | 0 |
| baseline | 2 | enabled | ticket_prefix | 71128 | 0 |
| baseline | 3 | enabled | ticket_prefix | 70500 | 0 |
| baseline | 4 | enabled | ticket_prefix | 71375 | 0 |
| baseline | 5 | enabled | ticket_prefix | 70784 | 0 |
| direct-frame | 1 | enabled | ticket_prefix | 71191 | 80000 |
| direct-frame | 2 | enabled | ticket_prefix | 71155 | 80000 |
| direct-frame | 3 | enabled | ticket_prefix | 71112 | 80000 |
| direct-frame | 4 | enabled | ticket_prefix | 71443 | 80000 |
| direct-frame | 5 | enabled | ticket_prefix | 70540 | 80000 |
| ready-order | 1 | enabled | any_ready_ticket | 0 | 0 |
| ready-order | 2 | enabled | any_ready_ticket | 0 | 0 |
| ready-order | 3 | enabled | any_ready_ticket | 0 | 0 |
| ready-order | 4 | enabled | any_ready_ticket | 0 | 0 |
| ready-order | 5 | enabled | any_ready_ticket | 0 | 0 |

## Verification

Archive SHA-256 `796ac6826b1de395012380d98249cb78263dbe5fc3e915db847e73eda706f39c`. The local verifier matched all 24 result and metadata
pairs to the plan, validated backend and switch settings. The download workflow checked the
archive checksum.
Cloud inventory confirmed removal of the VM, boot disk, SSH rule, egress
route, subnet, and VPC.
