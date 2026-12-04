# RFC 031 T2 — DATA completion progress attribution

## Method

One GCP `c4-standard-16-lssd` host ran three matched Point8 pairs with
V8 Worker, the B9 candidate profile, and the progress ring enabled. Each
run used eight synchronous writers, 80,000 puts, 1 KiB values, and a fresh
database. Baseline and trace runs used the same release bench binary and
sampled every API latency. The trace selected one ticket per 16-ticket
block, using the T1.3 stratified sampler. It also recorded each successful
durability group. Source revision `1f3d5bde4ef05e88213d0cd22a5b82939816b6db`
was built with an isolated bench-only patch.

The enqueue clock is taken at the direct-queue send boundary, immediately
before the send. The drain clock is taken when the received worker result
is converted to a coordinator event, including results received via the
progress wait. Apply ends after updating the coordinator's completion
state. The digest event marks ordered folding of the ticket, and the ready
cursor event marks contiguous eligibility. The trace validates every
sample against a group range and the group's FRONTIER and sync timestamps.
Durability groups must cover the complete ticket range without gaps.

The local smoke covered all events. Median paired overhead was −0.07%.
The GCP attribution uses the slowest 1% of the sampled API calls and
checks the 3% throughput-overhead gate again on the benchmark host.

## Finding

The queue accounted for nearly all of the measured CQE-to-ready gap in these
slow calls. Median enqueue-to-drain time was 188.6–206.2 µs in the three
runs, and it was the largest component in 148 of 150 tail samples. The
median times for CQE-to-enqueue, drain-to-apply, and ready-cursor advancement
after DATA and digest were each below 1 µs in every run. No run showed a
positive median digest-fold gap after application.

All 150 slow tickets matched a preceding durability group. Queue wait
overlapped its fdatasync in 136 cases. In 40 cases the completion was
enqueued during that fdatasync and drained after it finished. This
establishes that the driver often deferred work on completions already
in its queue while persisting a preceding group. It does not establish that
all queue delay can be removed or predict the resulting API P99.

Median probe overhead on GCP was +1.24% throughput. One of the three pairs
lost 8.15%, outside the 3% bound. The queue result replicated in the two
pairs with lower measured overhead.

## Isolated T2 candidate

The benchmark-only candidate lets the existing I/O Worker try to apply a
successor DATA completion while an earlier FRONTIER reservation is pending.
It uses the coordinator's existing validation, ordered digest fold, and
contiguous ready cursor under a nonblocking coordinator lock. Contention or
ineligibility sends the completion through the existing queue. A successful
inline apply still signals progress via the existing worker notification.
Only the durability driver reserves, writes, syncs, or publishes a FRONTIER.
The candidate is restricted to the Worker cursor path.

A deterministic test held the earlier reservation open, exercised the
contended-lock fallback, and applied two successor completions out of order.
The ready cursor crossed their gap only after both had arrived. Durable
publication stayed at the old boundary until the original reservation was
published, after which the same driver published the successors in order.
The local Point8 smoke completed all 80,000 puts with 1,216 inline applies
and 5,000 fully matched ticket samples. Six existing progress-cursor tests
and the driver-handoff regression test passed. No GCP performance score was
collected for this candidate. The candidate's local trace uses the former
enqueue event as a dispatch marker immediately before the inline attempt
or queue send.

## Coverage and probe overhead

| Trial | Baseline / trace puts/s | Trace throughput change | Baseline / trace P99 (µs) | Sampled API P99 (µs) | Tickets | Durability groups | Slow tickets |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 36,266 / 36,715 | +1.24% | 709.9 / 680.4 | 676.8 | 5000 | 10199 | 50 |
| 2 | 36,663 / 33,676 | -8.15% | 711.9 / 729.3 | 739.0 | 5000 | 10250 | 50 |
| 3 | 36,466 / 37,078 | +1.68% | 710.9 / 678.0 | 704.3 | 5000 | 10230 | 50 |

Median paired trace throughput change +1.24%.

## Components within the slowest 1% of sampled API calls

Durations are per-run medians within the slow cohort. The digest delay starts after DATA application and is zero if the ordered digest was already folded. The cursor delay is measured after both prerequisites.

| Stage | Trial 1 (µs) | Trial 2 (µs) | Trial 3 (µs) |
| --- | --- | --- | --- |
| CQE observed → completion enqueue | 0.8 | 0.8 | 0.8 |
| Enqueue → driver drain | 190.6 | 206.2 | 188.6 |
| Drain → completion applied | 0.6 | 0.8 | 0.8 |
| Applied → digest prefix folded | 0.0 | 0.0 | 0.0 |
| Both prerequisites → ready cursor advances | 0.5 | 0.5 | 0.5 |
| CQE → ready cursor advances | 192.2 | 210.9 | 190.9 |

## Prior group intervals

| Trial | Matched preceding group / tail | Queue wait overlaps prior fdatasync | Queue wait overlaps prior group | Enqueued during prior sync and drained after | Median fdatasync overlap when present (µs) | Queue wait largest component |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 50/50 | 47 | 47 | 17 | 130.1 | 49 |
| 2 | 50/50 | 45 | 45 | 13 | 132.7 | 50 |
| 3 | 50/50 | 44 | 44 | 10 | 127.1 | 49 |

## Verification

Diagnostic archive SHA-256 `aab8730c61deeadb445c43edb838c14ab9774e9f5d1c46e33c41ff6201710e45`.
Diagnostic patch SHA-256 `40b164e7e8daa85c54627588b073f59ac75c7c7c5216d42a98064ade554abb0a`.
Local candidate patch SHA-256 `0578c32d3fe7ddb1f8147b99a78fefb0f642cb0fc26ae03cd6bdea268b804cae`.
The host used ext4 on RAID0 across two NVMe Local SSDs. Local verification
validated the archive checksum, six run results and metadata pairs, plus
continuity and timing for the captured groups. The candidate and probe were
kept in an isolated worktree. The candidate compiled without the bench
feature. The VM, boot disk, SSH rule, route, subnet and VPC were removed
and their absence was verified.
