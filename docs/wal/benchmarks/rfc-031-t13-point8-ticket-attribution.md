# RFC 031 T1.3 — Point8 ticket and durability-group attribution

## Method

Run 80,000 synchronous Point puts with eight writers and 1 KiB values on one
GCP `c4-standard-16-lssd` host. Use V7 Parallel and V8 Worker from the same
release bench binary, fresh databases, and `--latency-sample-every 1`.
Keep the V8 candidate profile and progress ring enabled. There were five
uninstrumented runs and three trace runs per backend. Backend and instrument
order changed between rounds. The binary used base revision
`1f3d5bde4ef05e88213d0cd22a5b82939816b6db` plus an isolated bench-only patch.

The probe uses one reproducibly pseudorandom ticket per block of consecutive
tickets. It allocates bounded atomic slots and tracks call-to-ticket ownership
in writer-local state. It uses the same start and end times as the benchmark's
API histogram. The sample spans the ticket stream and avoids always choosing
the same ordinal within a durability group.

The 1-in-8 local smoke covered the required events but measured a paired V8
median throughput change of −3.03%, just outside the 3% allowance. At
1-in-16, the local paired changes were −1.14% for V7 and −0.53% for V8, so
that rate was used on GCP. The scoring gate is applied again to the GCP
trace versus baseline pairs for each backend.

The worker matches a successful DATA CQE to both the containing group's
ticket range and the I/O request that covers the ticket's physical DATA
range. The eligible-prefix boundary is the later of contiguous DATA
completion and digest-prefix publication in V7. In V8 it is advancement of
the validated ready cursor. FRONTIER selection identifies a successful
durability group by its half-open ticket range. Both formats mark actual
FRONTIER write, fdatasync, and durable publication boundaries. The final
publication-to-return interval includes wakeup, WAL return, memtable and
MVCC work. It does not isolate follower scheduling.

The report ranks all API-bearing samples, then examines the valid traces in
the slowest 1%. Missing API timings, unmatched group ranges, missing
internal events, and non-monotonic spans are counted independently of valid
samples. No incomplete trace contributes a zero-duration stage or is
replaced with a faster trace. Reported stage medians and longest-stage
shares summarize the per-run slow cohorts.

## Findings

The uninstrumented comparison reproduced the Point8 tail gap. V8 Worker
delivered 36,960 puts/s with P99 of 666.9 µs, versus 36,256 puts/s and
458.6 µs for V7 Parallel. The paired V8 throughput, CPU/Put and P99 changes
were +2.78%, +11.58% and +45.43%.

The trace met the 3% limit on paired median throughput in both backends.
V7 had one pair below the limit (−7.28%) and two within it. The trace
sample's P99 differed from the full histogram by as much as 46.0 µs on
V8, so the analysis focuses on phase attribution within the sampled tail.
All 30,000 selected tickets had API timing, a matching group range, and
chronological phase data.

The largest median increase within the slow cohort occurred between DATA
CQE and eligible prefix (16.8 to 198.6 µs). This held in every round. The
per-run tail median ranged from 16.4 to 17.1 µs on V7 and 190.6 to 207.2 µs
on V8. Admission to DATA CQE also
increased (157.8 to 232.3 µs) and was the longest span in a median 66% of
the V8 tail. This span includes producer work, submission and I/O. The
probe does not isolate the device service time. The eligible-prefix-to-group
interval increased from 44.9 to 71.5 µs. The sample's independent stage
medians cannot be added to explain the baseline P99 difference.

FRONTIER write and fdatasync medians within the slow cohort increased by
8.0 and 7.0 µs, respectively. Durable publication to Put return fell from
59.5 to 32.9 µs. Every run's slow cohort had a median of eight tickets in
its matched sync group.

### Adjacent durability groups

When the preceding group also has a sampled ticket, its exclusive upper
bound matches the slow ticket's group start. In those matches, compare
the slow ticket's CQE-to-eligible-prefix interval with the preceding
group's fdatasync interval.

| Backend | Trial | Slow puts with a sampled preceding group | Overlapped preceding fdatasync |
| --- | --- | --- | --- |
| V7 Parallel | 1 | 6 | 0 |
| V7 Parallel | 2 | 10 | 2 |
| V7 Parallel | 3 | 6 | 0 |
| V8 Worker | 1 | 5 | 2 |
| V8 Worker | 2 | 5 | 4 |
| V8 Worker | 3 | 3 | 2 |

Some V8 ticket prefixes became eligible after the prior sync finished even
though the tickets' DATA CQEs had already been observed. This is consistent
with delay across durability groups. The preceding group is visible for
only 13 of 150 V8 tail samples and 22 of 150 V7 tail samples. The table
cannot establish how often this happens across the tail, or distinguish
delayed completion application from a missing earlier ticket or digest.

### Decision

Retain production settings. T1.3 identifies a pre-FRONTIER target for T2
if the effort continues. The bounded candidate is how completion
application and ready-prefix advance interact with an in-flight preceding
sync. The evidence supports inspecting that handoff and keeping any
candidate separate from FRONTIER persistence, coalescing policy and
follower changes. It does not establish a safe production change or a
measured recovery of the P99 gap.


## Baseline

| Backend | Puts/s | CPU/Put (µs) | P99 (µs) | P999 (µs) | Trace throughput Δ vs same backend |
| --- | --- | --- | --- | --- | --- |
| V7 Parallel | 36,256 | 38.77 | 458.6 | 809.7 | +0.00% |
| V8 Worker | 36,960 | 43.42 | 666.9 | 869.5 | +0.00% |

V8 paired vs V7 for puts/s, CPU/Put, P99 and P999: +2.78%, +11.58%, +45.43%, +13.37%.

## Trace

| Backend | Puts/s | CPU/Put (µs) | P99 (µs) | P999 (µs) | Trace throughput Δ vs same backend |
| --- | --- | --- | --- | --- | --- |
| V7 Parallel | 36,455 | 38.72 | 453.3 | 787.7 | -0.08% |
| V8 Worker | 37,836 | 43.12 | 663.7 | 881.3 | +0.74% |

V8 paired vs V7 for puts/s, CPU/Put, P99 and P999: +3.79%, +12.48%, +47.34%, +11.87%.

The paired trace-throughput changes by round were V7 Parallel -7.28%, +0.62%, -0.08% and V8 Worker +0.74%, +0.50%, +2.37%.

## Sample coverage and latency

| Backend | Run | Valid | Missing API | Unmatched group | Missing events | Non-monotonic | Valid tail / selected tail | Sample / full API P99 (µs) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| V7 Parallel | 1 | 5000 | 0 | 0 | 0 | 0 | 50/50 | 480.0 / 472.7 |
| V7 Parallel | 2 | 5000 | 0 | 0 | 0 | 0 | 50/50 | 448.6 / 450.4 |
| V7 Parallel | 3 | 5000 | 0 | 0 | 0 | 0 | 50/50 | 448.7 / 453.3 |
| V8 Worker | 1 | 5000 | 0 | 0 | 0 | 0 | 50/50 | 593.1 / 636.3 |
| V8 Worker | 2 | 5000 | 0 | 0 | 0 | 0 | 50/50 | 617.7 / 663.7 |
| V8 Worker | 3 | 5000 | 0 | 0 | 0 | 0 | 50/50 | 676.3 / 668.8 |

## Phases within the slowest 1% of sampled API calls

| Stage | V7 tail median (µs) | V8 tail median (µs) | V7 longest-phase share | V8 longest-phase share |
| --- | --- | --- | --- | --- |
| Put entry → ticket admission | 3.4 | 8.0 | 4.0% | 2.0% |
| Ticket admission → DATA CQE | 157.8 | 232.3 | 48.0% | 66.0% |
| DATA CQE → eligible prefix | 16.8 | 198.6 | 12.0% | 30.0% |
| Eligible prefix → group selection | 44.9 | 71.5 | 28.0% | 0.0% |
| Group selection → FRONTIER write | 3.1 | 5.7 | 0.0% | 2.0% |
| FRONTIER write | 38.3 | 46.3 | 0.0% | 0.0% |
| FRONTIER write end → fdatasync | 0.4 | 0.3 | 0.0% | 0.0% |
| fdatasync | 114.4 | 121.4 | 4.0% | 0.0% |
| fdatasync end → durable publication | 7.7 | 5.9 | 0.0% | 0.0% |
| Durable publication → Put return | 59.5 | 32.9 | 2.0% | 0.0% |

### Ticket and sync group counts in each tail

| Backend | Trial | Valid slow puts | Distinct sync groups | Median tickets in matched group |
| --- | --- | --- | --- | --- |
| V7 Parallel | 1 | 50 | 49 | 8.0 |
| V7 Parallel | 2 | 50 | 49 | 8.0 |
| V7 Parallel | 3 | 50 | 50 | 8.0 |
| V8 Worker | 1 | 50 | 49 | 8.0 |
| V8 Worker | 2 | 50 | 49 | 8.0 |
| V8 Worker | 3 | 50 | 49 | 8.0 |

## Verification

The GCP host used ext4 on RAID0 across two NVMe Local SSDs.
The benchmark patch passed formatting, a non-bench library check, a release
bench build, and local Point8 coverage and throughput smokes.

Archive SHA-256 `7914e2e24814aaf400a94c2d80339546036414e30698a1bdfb79b9f494ca5cc2`. Benchmark patch SHA-256 `7925bc65ed2c9fd07ab31d98248d1812b08b0e34c7259d8a802c7525660e148e`.
Local verification checked the archive checksum, plan, settings, and all 16
run results and metadata. The probe patch is retained with the archive.
Cloud inventory confirmed removal of the VM, boot disk, SSH rule, egress
route, subnet, and VPC.
