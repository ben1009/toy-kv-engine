# Post-584 WAL CPU attribution

Use `950bdc4b` as the source baseline. Compare Point1, Point8, and Point16
with V8 Parallel, 100,000 puts, 1 KiB values, compaction disabled, direct
FRONTIER, and 1 MiB Point lookahead on the same C4 Local SSD host.

| Capture | Point1 | Point8 | Point16 |
| --- | ---: | ---: | ---: |
| Full sampled attribution | 3 | 3 | 3 |
| CPU stack profile and scheduler counts | 1 | 1 | 1 |

## Measurements

| Path | CPU stages to report |
| --- | --- |
| Producer | Input, preflight, admission, frame finish |
| Sequencer | Lock wait and hold |
| DATA submission | Lock wait, extent check, group build, channel send |
| Durability follower | Lock, wait, wakeup and predicate recheck |
| Durability driver | Coalescing, FRONTIER and resource retirement |
| MVCC | Publication, spin and signal wait |
| Kernel | Futex, scheduler, io_uring, pwrite and fdatasync |

Use the historical full attribution capture as the reference for probe
settings. Keep its existing CPU-clock observations where they cover the
required phases. Add diagnostic probes for missing boundaries before the
capture. Wall time can explain blocking but cannot substitute for CPU time.
Use separate stack capture runs for kernel attribution. Record successful
thread wakeups, context switches, and mutex acquisitions per successful Put.
Keep notification attempts and sampled contention statistics separately
labeled from actual wakeups and exact acquisition counts.

Normalize producer and MVCC samples to successful Puts. Weight driver CPU by
covered tickets and scale follower CPU by the fraction of operations that
actually wait. Report sample counts, coverage, and per-run values before taking
medians. Producer subphases and inclusive stack costs overlap their parents.
Use exclusive costs for sums and bound any proposed savings by the measured
work the change can remove. Use 3–5 μs/Put as a screening target for the next
experiment. Blocked time and profiler percentages alone do not establish
achievable savings.

## DATA submission attribution

Sampled publish calls report ordered single frame and pending fallback
contributions separately. A fallback sample includes work performed by that
caller for any groups it drains. The denominator includes all publish samples,
so the two path contributions can be summed per phase for this Point workload.
Submission mutex hold CPU includes nested work. GroupSlots acquisition excludes
capacity waits after acquisition. Phase durations do not form disjoint totals.

## Status

Follower outcomes and DATA submission have bench probes. Scheduler collection
summary supports a system-wide `perf script --show-lost-events -i perf.data` trace and filters successful
wakeups by target TID and context switches by outgoing TID. Keep the recorder
and decoder stderr with the trace and reject captures with lost records. Capture all
benchmark TIDs across the workload lifetime, and restrict the trace window
to measured work before dividing by successful Puts. The live capture,
including validation of the workload TID inventory, and the 12 GCP captures
are pending review.
