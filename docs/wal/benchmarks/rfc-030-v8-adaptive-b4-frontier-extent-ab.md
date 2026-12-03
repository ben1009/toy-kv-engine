# RFC 030 B4 Solo Point FRONTIER extent A/B

The candidate lets the FRONTIER of a single-frame Solo Point write register
Lookahead when the FRONTIER starts a new 1 MiB extent. It uses the same
first-owner registry and preparation worker as DATA. A previously claimed
FallocateOnly window keeps its policy. The worker initializes from its prepared
cursor before the FRONTIER is written. The control removes only the new
registration call. Both builds use the same measurement harness.

The test pairs control and candidate five times per alignment on a single
C4 VM. Within each pair, both arms use the same burst. Repetitions 1, 3,
and 5 use Batch64; repetitions 2 and 4 use Point8. The arm order and alignment
order reverse on even repetitions. Each run uses a fresh database and two
burst-to-Point1 transitions. When necessary, an untimed two-frame Point write
shifts the WAL cursor by three frames, including its FRONTIER. The harness
checks the requested parity, and a separate check reads the actual frame
headers at every 1 MiB boundary in each scored recovery interval.

The initial Point1 phase has 5,000 puts. Each returned Point1 phase has 10,200
puts, with the initial 200 excluded from recovery scoring. Scoring pools the
two 10,000-put recovery intervals per run for paired deltas. Recovery ratios
are also calculated for individual intervals against their own initial Point1
throughput. The Point8 and Batch64 guardrails use the two corresponding burst
windows, and the steady Point1 guardrail uses the initial phase.

The A/B uses the Round-3 harness and diagnostics at
`8dfc0c377ff52b88f485c10480bb0ff60e96381d` plus two retained source patches.
The measured runs record process CPU per put and cumulative WAL `fdatasync`
time and sync counts at window boundaries. Both arms use diagnostic builds.
The final V7/V8 same-host qualification remains pending.

## Phase-change results

All 20 runs on the C4 Local SSD VM completed and passed the archive and
physical alignment checks. Each run kept the same WAL files, produced no SSTs
during the measurement, demoted twice, and rebased once. The scored recovery
writes all used SoloDirect.

| Alignment | Arm | Recovery throughput | CPU per put | WAL `fdatasync` per sync | Recovery vs. initial Point1 |
| --- | --- | ---: | ---: | ---: | ---: |
| DATA-first | Control | 12,432 puts/s | 22.82 µs | 5.04 µs | 104.3% |
| DATA-first | Candidate | 12,317 puts/s | 22.75 µs | 4.65 µs | 115.0% |
| FRONTIER-first | Control | 5,467 puts/s | 38.47 µs | 96.39 µs | 45.3% |
| FRONTIER-first | Candidate | 12,454 puts/s | 22.86 µs | 4.96 µs | 105.1% |

The absolute figures are medians across runs. The recovery ratio is the median
across the ten individual recovery intervals per arm and alignment.
FRONTIER-first recovery improved by **128.15%** on paired throughput, with
**40.27%** less process CPU per put and **94.86%** less `fdatasync` time per
sync. Every candidate FRONTIER-first interval recovered at least **100.3%** of
initial Point1 throughput.

| Throughput guardrail | Pairs | Candidate vs. control, paired median |
| --- | ---: | ---: |
| Initial Point1 | 10 | −1.60% |
| DATA-first recovery | 5 | −0.58% |
| Point8 burst | 4 | −0.23% |
| Batch64 burst | 6 | −3.47% |

The Batch64 burst result missed the −2% gate. Those short bursts had
substantial run-to-run variation. For example, in the first DATA-first pair
the candidate was 18.47% faster in the first burst and 10.70% slower in the
second. The steady Batch64 follow-up measures the guardrail independently.

The main archive is `bench-results/b4-extent-ab/b4-extent-ab.tar.gz`, SHA-256
`9f9acc4bc3aa7ecc960b2ead4110ca35a8047b06c9d582226bd33212619ff895`.
The candidate patch SHA-256 is
`224b30bb56bb4bd21f82c5c9a3fea5c8af107f5fbd013d183a73365ecc4a6d4e`.
The control reversal SHA-256 is
`3d2bda7d7288a9cf4c6c35e82a72a476759cc80209c3f5065af654c9d3f8f2bd`.

## Steady Batch64 follow-up

On the same VM, five counterbalanced pairs ran 524,288 puts per arm with eight
writers, 1 KiB values, and 64-entry batches using `write-perf`. This follow-up
used the same two source variants without Adaptive diagnostic counters.

| Metric | Control median | Candidate median | Paired median change |
| --- | ---: | ---: | ---: |
| Throughput | 609,978 puts/s | 609,755 puts/s | −0.19% |
| Process CPU per put | 4.03 µs | 4.15 µs | +2.78% |
| WAL `fdatasync` per sync | 130.31 µs | 133.06 µs | −0.49% |

All five throughput pairs stayed within the 2% regression limit. Steady-state
throughput passes, and the mixed-phase Batch64 throughput result remains below
its gate. The steady Batch64 CPU increase also exceeds 2%. These measurements
leave the Batch64 guardrail incompletely resolved.

The follow-up archive is `bench-results/b4-extent-ab/b4-extent-ab-batch.tar.gz`, SHA-256
`8fc51fb2fba1b6659d506a94ca9a66a10cb7a243e0a6d19ee9564100a96b06b9`.
The archives contain the planned runs, result/metadata pairs, source hashes,
and the scripts used to verify frame placement and run the Batch64 follow-up.
The phase-change results observed Direct DATA and FRONTIER, a buffered sync
handle, Cursor direct completion and Candidate Target8, on ext4 over two
bundled NVMe Local SSDs in RAID0.

Local verification passed the library check without bench instrumentation, benchmark
Clippy with warnings denied, formatting, and 11 targeted extent-policy and
Adaptive regression tests. Final uninstrumented V7, V8 Worker, and V8 Adaptive
same-host qualification remains pending.
