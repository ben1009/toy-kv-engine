# RFC 031 T1 — Point8 tail latency attribution

T1 localizes the largest observed tail delay to **ticket admission through
durable frontier publication**. On this host, the uninstrumented V8 Worker
retained a 5.10% paired throughput advantage over V7 Parallel. Its P99 was
28.62% higher and its process CPU per Put was 11.03% higher. The absolute
median P99 gap was 158.3 µs on this host. B9 measured 252.4 µs.

## Method

All 34 runs used the same `c4-standard-16-lssd` VM in `us-central1-c`, with
ext4 on RAID0 across two 375 GiB NVMe Local SSDs. Each fresh database received
80,000 synchronous Point puts from eight writers with 1 KiB values. Each pair
alternated backend order by group and repetition. The same release binary
(`--no-default-features --features bench`) exercised both formats, with all
API latencies sampled. Source revision
`1f3d5bde4ef05e88213d0cd22a5b82939816b6db` used an empty patch. The harness
checked the effective format and backend on every run.

V8 used the B9 candidate profile with the progress ring enabled in the
baseline, commit-order, CPU, and MVCC groups. The existing Completion timeline
requires the ring to be disabled. The Completion group used the bench-only
override and validated the effective ring setting at both ends of the run.
Timing from this group describes that ring-disabled configuration. Its
throughput delta includes the configuration change and instrumentation.

## Interpretation

- **Pre-durability is the primary investigation target.** Among the slowest
  complete commit traces, admission-to-durable was the largest span in 99.4%
  of V8 puts versus 96.3% of V7 puts, using per-run median shares. Its typical
  duration within the tail increased from 703.4 to 828.9 µs. This interval
  includes frame preparation, submission, DATA completion, prefix progress,
  and FRONTIER durability. The commit trace does not isolate those mechanisms.
- **Submission readiness and completion publication merit the next focused
  check.** With the ring disabled, V8 frame-ready-to-submit P99 was 179.54 µs
  versus 39.75 µs for V7. Its DATA submit-to-CQE P99 was lower (111.27 vs
  156.82 µs). Result send-to-receiver and receiver-to-publish were slower.
  The V8 timeline identified a prefix blocker in 496–523 of 625 samples per
  run, versus 443–458 in the V7 common timeline. Blocker presence alone does
  not establish blocker duration or how much of the production tail it explains.
- **MVCC contributes in individual slow puts.** Out-of-order publication was
  more frequent in V8 (44.96% vs 19.36%). The independent MVCC group measured
  a lower V8 publication P99 (51.99 vs 78.40 µs). The commit traces showed
  a larger typical V8 publication span within the slow Put cohort, but
  publication was never its largest span in any V8 run.
- **The producer CPU result warrants attention.** In the ring-enabled CPU
  group, median sampled producer cost rose from 7.46 to 21.54 µs. V8's
  sampled frame-finish median was 11.30 µs and its frames-ready submission
  median was 6.59 µs. Those subspans can overlap and are not additive. The
  producer measurements also have different scope from whole-process CPU.

The commit trace reduced throughput by 34.47% in V7 and 44.18% in V8. It
covers the first 16,384 selected operations per run, so its durations cannot
allocate the uninstrumented 158.3 µs P99 gap. Independent diagnoses are
corroborating evidence, without per-Put matching across runs. The next
single-mechanism investigation should test whether frame readiness and
submission ordering delay progress with the ring enabled, before choosing
a T2 change.

## Performance and instrumentation effect

Absolute values are per-run medians across repetitions. Throughput deltas for diagnostic groups use the uninstrumented median of the corresponding backend as reference. The V8 Completion delta also includes the ring override.

| Group | Backend | Puts/s | CPU/Put (µs) | P50 / P99 / P999 (µs) | Throughput vs baseline |
| --- | --- | --- | --- | --- | --- |
| baseline | V7 Parallel | 34,325 | 38.77 | 211.4 / 563.2 / 1,058.7 | +0.00% |
| baseline | V8 Worker | 36,273 | 43.55 | 193.9 / 721.6 / 1,027.8 | +0.00% |
| commit-order | V7 Parallel | 22,493 | 56.46 | 335.8 / 778.1 / 1,561.4 | -34.47% |
| commit-order | V8 Worker | 20,249 | 64.91 | 362.6 / 1,037.8 / 1,661.1 | -44.18% |
| completion | V7 Parallel | 33,823 | 39.40 | 213.7 / 608.4 / 1,296.1 | -1.46% |
| completion | V8 Worker | 33,870 | 45.47 | 205.0 / 771.1 / 1,249.5 | -6.63% |
| cpu | V7 Parallel | 34,087 | 39.07 | 211.4 / 572.5 / 943.4 | -0.70% |
| cpu | V8 Worker | 35,345 | 43.65 | 198.0 / 729.8 / 985.4 | -2.56% |
| mvcc | V7 Parallel | 33,996 | 39.26 | 210.9 / 610.4 / 1,187.0 | -0.96% |
| mvcc | V8 Worker | 34,812 | 44.53 | 199.4 / 709.3 / 1,002.4 | -4.03% |

## Slowest 1% of complete commit traces

The trace starts at timestamp reservation, so the measured span excludes earlier Put work. The bounded recorder selects the first eligible operations. Invalid records are excluded before ranking on reservation-to-return duration. Trace sample counts and API P99 show the coverage and perturbation. Each row reports one run.

| Backend | Trial | Complete | Missing stage | Out of order | Dropped records | Dropped frontier events | Tail count | Trace / API P99 (µs) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| V7 Parallel | 1 | 16384 | 0 | 0 | 0 | 0 | 164 | 762.2 / 731.3 |
| V7 Parallel | 2 | 16384 | 0 | 0 | 0 | 0 | 164 | 614.5 / 891.8 |
| V7 Parallel | 3 | 16384 | 0 | 0 | 0 | 0 | 164 | 743.8 / 778.1 |
| V8 Worker | 1 | 16384 | 0 | 0 | 0 | 0 | 164 | 1122.8 / 1107.3 |
| V8 Worker | 2 | 16384 | 0 | 0 | 0 | 0 | 164 | 889.0 / 1037.8 |
| V8 Worker | 3 | 16384 | 0 | 0 | 0 | 0 | 164 | 878.4 / 1028.9 |

Each duration summary is the median of the three per-run tail medians. The last two columns show the median share of slow Puts for which that span was the longest.

| Span | V7 tail median (µs) | V8 tail median (µs) | V7 longest share | V8 longest share |
| --- | --- | --- | --- | --- |
| Admission | 1.4 | 2.1 | 1.2% | 0.6% |
| Admission to durable frontier | 703.4 | 828.9 | 96.3% | 99.4% |
| Durable frontier to WAL return | 122.4 | 141.4 | 0.6% | 0.0% |
| WAL return to memtable publication | 2.9 | 3.0 | 0.0% | 0.0% |
| Memtable publication to MVCC entry | 0.3 | 0.3 | 0.0% | 0.0% |
| MVCC publication | 1.1 | 22.4 | 0.0% | 0.0% |
| MVCC complete to Put return | 3.2 | 2.1 | 1.2% | 0.0% |

## Independent diagnostics

| Diagnostic | Metric | V7 Parallel | V8 Worker |
| --- | --- | --- | --- |
| completion | Frame ready → submit request P99 | 39.75 µs | 179.54 µs |
| completion | Worker queue → accept P99 | 28.05 µs | 27.84 µs |
| completion | DATA submit → CQE P99 | 156.82 µs | 111.27 µs |
| completion | Result send → receiver P99 | 23.28 µs | 47.90 µs |
| completion | Receiver → DATA completion publication P99 | 10.61 µs | 33.05 µs |
| mvcc | Out-of-order publication | 19.36% | 44.96% |
| mvcc | Waited for predecessor | 19.36% | 44.96% |
| mvcc | MVCC publication wall P99 | 78.40 µs | 51.99 µs |
| mvcc | MVCC Condvar wall P99 | 67.28 µs | 43.85 µs |
| cpu | Sampled producer CPU P50 | 7.46 µs | 21.54 µs |
| cpu | Sampled producer CPU P99 | 31.55 µs | 49.54 µs |

## Verification

Archive SHA-256 `3a9d9f0c1dd00ffc78340a54db4bb3c074f3da38c63b5d215a2aada9906b4586`. Local validation matched the archive checksum,
plan, source and binary metadata, and the result for each of the 34 runs.
Cloud inventory confirmed that the VM, boot disk, SSH rule, egress route,
subnet and VPC were removed.
