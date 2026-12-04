# RFC 031 — V8 Parallel Point Tail Latency Optimization

**Status**: Closed / No production change

## Closure Decision

RFC 031 closed after 129 GCP runs across T1, T1.1, T1.2, T1.3, T2, and T3
(34, 24, 23, 16, 6, and 26 runs, respectively). No candidate passed
qualification. The original Point2/4/8 P99 and Point8 CPU/put targets were
not achieved. T4–T6 will not run under this RFC.

In T3, inline completion reduced the slow cohort's median CQE-to-ready
interval from 199.70 µs to 2.10 µs. Scored Point8 P99 increased by 1.45%
on the paired median, missing the 15% reduction gate. The offline analysis
found about 100 µs between the later of ticket readiness and previous
durable publish and the next group selection. This interval includes
coalescing and progress waits, so the trace cannot isolate driver handoff
cost. The candidate is retained on the experiment branch.
[T3 qualification and offline analysis](../docs/wal/benchmarks/rfc-031-t3-inline-worker-completion.md)

V8 Worker remains the default and Adaptive remains opt-in in builds with
the `bench` feature. The production path retains the progress ring, single-flight activation, the 50 ms
demotion cooldown, the 64-Point streak, dynamic 100/400 µs coalescing,
ticket-prefix DATA submission, and the existing FRONTIER durability
protocol. Medium-concurrency Point tail latency remains a known gap.

## Targets

Use V8 Worker and compare it against V7 Parallel on the same host. Preserve
the Point throughput reached in B9 while reducing latency and CPU cost.
Adaptive and its transition policy are outside the optimization scope.

| Metric | V7 Parallel (B9) | V8 Worker (B9) | B9-based reference target |
| --- | ---: | ---: | ---: |
| Point2 P99 | 376.5 µs | 453.4 µs | ≤395 µs |
| Point4 P99 | 391.0 µs | 504.3 µs | ≤411 µs |
| Point8 P99 | 453.6 µs | 706.0 µs | ≤476 µs |
| Point8 CPU/Put | 38.55 µs | 42.62 µs | ≤39.32 µs |

[B9 qualification](../docs/wal/benchmarks/rfc-030-v8-b9-final-qualification.md)

For each uninstrumented run, record API P99 from its latency histogram,
throughput in puts/s, and process CPU time divided by completed puts. Report
the median of the five run-level values for each backend and metric.

Final qualification uses the median of five within-pair ratios on the same
host. Divide the candidate value by the corresponding control value in each
pair, then take the median. The B9-based values above are reference targets.
All of the following relative gates must pass.

- Point2/4/8 P99 must be at most 105% of V7 Parallel.
- Point8 CPU/Put must be at most 102% of V7 Parallel.
- Point and Batch throughput must be at least 98% of the current V8 Worker.
- Point1 CPU/Put must be at most 102% of the current V8 Worker.

## T1 Point8 attribution

[Same-host T1 results](../docs/wal/benchmarks/rfc-031-t1-point8-tail-attribution.md)

Run 80,000 synchronous Point puts from eight writers with 1 KiB values on one
GCP C4 Local SSD host. Build both arms from the same revision, use fresh
databases, alternate backend order, and verify the effective WAL format and
backend. Use the B9 V8 candidate profile. Pass `--latency-sample-every 1`
in every run to capture each Put latency in the benchmark histogram.

| Run group | Existing option | Runs per backend |
| --- | --- | ---: |
| Baseline | Diagnostics off | 5 |
| Commit order | `--commit-order-trace-limit 16384` | 3 |
| Completion timeline | `--wal-completion-timeline --wal-completion-timeline-sample-every 128` | 3 |
| CPU attribution | `--wal-cpu-attribution-sample-every 128` | 3 |
| MVCC publication | `--mvcc-publication-sample-every 128` | 3 |

Add three uninstrumented V8 Worker runs with the ring disabled to calibrate
the Completion group. This brings the T1 design to 37 runs. If the initial
34 runs are already complete, collect the calibration in the follow-up with
a fresh same-host ring-enabled baseline. Use one diagnostic at a time. Report
each group's throughput relative to its uninstrumented backend median to make
instrumentation effects visible. The uninstrumented baseline supplies the
performance scores. HOL, durability and mutex sampling remain available for
a focused follow-up.

The existing completion timeline requires the V8 progress ring to be disabled.
Use the benchmark-only override for the V8 Completion group and verify the
effective setting. Its throughput delta includes both the override and sampled
instrumentation. Its timing describes the ring-disabled path. The V8 baseline,
commit trace, CPU and MVCC groups use the B9 progress-ring setting.

Analyze the slowest 1% of complete, chronological commit traces in each run.
Use common boundaries in both formats: timestamp reserved, ticket admitted,
durable frontier published, WAL return, memtable publish complete, MVCC
publication entry, MVCC publication complete, and Put return. Report missing,
out-of-order and dropped records. The recorder selects the first 16,384
eligible timestamp reservations. This early-run cohort is not a random sample
of all 80,000 puts and may include startup effects. The reservation-to-return
span excludes pre-reservation work. Check how the trace cohort's tail compares with the measured API distribution. Report
adjacent spans and the largest span per slow Put without summing stage
percentiles. Use each separate diagnostic to corroborate hypotheses, without
joining observations across runs as if they came from the same Put.

Candidate bottlenecks include durable-prefix HOL, MVCC predecessor waits,
durability driver and follower handoff, commit-group distribution, and io_uring
completion handoff.

## Follow-up gates

- T2 targets one mechanism supported by T1.
- T3 verifies the change with a same-host Point8 A/B.
- T4 extends qualification to Point2/4/8/16.
- T5 checks Point1 and Batch for regressions.
- T6 revisits the default backend decision after Worker qualification.
