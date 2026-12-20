# V8 durability cycle timing on Z3

**The C512 trace accounts for 323.92 of 324.86 µs per group.** The two
intervals worth splitting next are publication to the next FRONTIER submit
(71.72 µs) and FRONTIER completion observation to Fsync submit (36.77 µs).
Together they occupy about a third of the cycle. They may include necessary
DATA processing, wakeups and queue work. The trace cannot tell how much time
could be recovered by changing the implementation.

## Single-cycle timing

The [nine Z3 traces](z3.csv) come from the [phase two capture](../rfc-039-i763-z3-phase2-20261219/README.md)
at e280b764. One SSD, P16, W=C, eight Tokio workers, writev cap 8, one
instrumented run per configuration, 128,000 puts within one segment.
Run 086 measured 221,236 TPS in 578.567 ms with 1,781 groups. The roughly
240k Release results came from different processes. Use the trace's own
elapsed time and group count for this calculation.

All times below are mean µs per group. T3 and T5 mark the start of a batch
submit call. T4 and T6 mark completion observation by the worker. T7 marks
durable cursor publication. Resource cleanup and wakeups can continue past T7.

| C | Groups | KV/group | Previous T7 → T3 | FRONTIER T3 → T4 | T4 → T5 | Fsync T5 → T6 | T6 → T7 | Window/group |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|128|3576|35.79|48.8|51.3|18.5|67.6|18.7|205.2|
|256|2550|50.20|59.2|55.7|24.2|84.9|25.3|249.9|
|512|1781|71.87|71.72|68.73|36.77|109.85|36.88|324.86|

At C512, sum 1,780 inter-group intervals and 1,781 T3–T7 intervals,
then divide by 1,781. The first and last window boundaries account for
the remaining 0.93 µs/group using unrounded values.

- The wider Fsync timer (146.26 µs) starts when the state machine requests
  Fsync. It includes 36.41 µs before T5, already inside T4–T5. T5–T6
  includes submission, kernel execution and delay until the worker observes
  the CQE. Device service time alone is unknown.
- The FRONTIER timer (81.07 µs) spans state-machine initiation through
  completion handling. Its extra 12.33 µs straddle the T3 and T4 boundaries.
- At C512 with two cycles and two Fsync slots, 2,444 of 2,924 cycles
  overlapped. Elapsed time per group fell to 195.73 µs, but so did group
  size to 43.78 KV. The previous T7 → T3 metric clamps negative gaps to
  zero. Only apply the serial sum to the single-cycle configuration.

## Producer supply and overlap

| C | Credit µs/put | Permit µs/put | Ready tickets | Inflight DATA SQEs | Both zero | Readiness after prior publish µs | Selection after readiness µs |
|---|---:|---:|---:|---:|---:|---:|---:|
|128|0.219|0.215|35.31|1.98|0.084%|30.79|5.52|
|256|0.206|0.217|49.71|2.36|0.118%|37.62|6.52|
|512|0.262|0.244|71.62|2.66|0.168%|47.08|6.11|

No queued Credit grants were recorded in these three runs. The acquisition
timer excludes subsequent admission. Backlog observations follow Fsync
completion batches and ready-prefix advancement. At C512 the mean ready
count nearly matches the next group's typical size. Sustained starvation
looks unlikely at those observation points. A zero sample can still hide
queued commands or out-of-order completions.

For C512, head inputs become ready at the later of observed DATA completion
and producer readiness. T1 is when the worker observes the contiguous prefix.
T2 is group selection. Clip both intervals at the previous T7.

1. Inputs to T1 averaged 269.30 µs. Subtract the positive part of prior T7
   minus input time (229.69 µs), then add back the positive part of prior T7
   minus T1 (7.46 µs). This leaves **47.08 µs** using unrounded values.
2. T1 to T2 averaged 13.57 µs, leaving **6.11 µs** after removing the same
   7.46 µs overlap. Coalescing and coordinator retry averaged 0.84 and 0.26 µs.
3. T2 to T3 averaged 18.41 µs. The three terms total about 71.60 µs.
   Late inputs and different first-cycle denominators can affect the comparison
   with the 71.72 µs inter-group mean.

The [cycle trace producer](../../../../kv-engine/src/wal/v8/leader.rs),
[worker readiness ring](../../../../kv-engine/src/wal/v8/worker_durability.rs)
and [benchmark aggregation](../../../../kv-engine/src/bin/write-perf.rs)
define these timestamps. For run 086, the [resume recorder](../../../../kv-engine/src/mem_table.rs)
kept 65,536 samples and dropped 60,176. Waits of at least 500 µs qualify
in addition to every sixteenth ticket. The retained 345.7 µs publish-to-resume
mean cannot establish Tokio saturation or be added to the serial cycle.

## Fresh Z3 validation at f4893a2f

**The Fsync enqueue-to-submit interval accounts for nearly all of T4–T5.**
Across three cycle-only captures the median per-run mean was 42.25 µs
for enqueue to submit and 42.79 µs for T4–T5. The Fsync submit syscall
averaged 8.86 µs, followed by 99.76 µs until the worker observed completion.
The worker also observed 46.98 DATA CQEs per cycle during Fsync. A shorter
enqueue delay could change DATA progress and group size. Measure both before
altering submission order.

This is a fresh six-run diagnostic capture on one z3-highmem-16-highlssd in
us-east1-b. Only nvme1n1 backed the 128 GiB dm-linear ext4 volume. Native
Async, Direct Tokio, C512/W512, P16, eight Tokio workers, writev 8, single
cycle and Fsync, 1 MiB sliding lookahead, 1 KiB values, no compaction.
Each fresh database received 49,152 puts. Order was cycle1, sample1,
sample2, cycle2, cycle3, sample3. The shorter windows keep the full client
trace below the recorder capacity. No segment rotation was measured.

[Per-run cycle counters](probe-checks.csv) are normalized by cycle count.
The table reports the median of three run means for each instrumented build.
Both builds enable worker critical-path counters and full client tracing.

| Interval (µs) | Cycle trace | With ticket probe |
|---|---:|---:|
| Previous publication → FRONTIER submit | 78.63 | 83.59 |
| FRONTIER submit → observed completion | 72.72 | 79.69 |
| FRONTIER completion → Fsync submit | 42.79 | 46.80 |
| Fsync submit → observed completion | 108.62 | 110.36 |
| Fsync completion → publication | 35.32 | 36.57 |
| Publication → resume, all clients | 336.33 | 319.84 |

All 294,912 client resumes matched valid cycles. Client-side time overlaps
other requests and subsequent cycles. Publication work spans T7. In the
cycle-only build the full publish function averaged 62.51 µs/group,
including 29.70 µs retiring resources and 0.52 µs waiting for the coordinator
lock. These nested intervals cannot be added to the table.

### Ticket-level diagnostics

[Per-run ticket stages](ticket-stages.csv) cover 18,432 tickets with all 17
timestamps present and ordered. Each column below is the median of the three
corresponding per-run statistics. Values are µs per sampled ticket. The
P99 column uses nearest rank. Medians and percentiles do not add, and
ticket weighting favors larger groups.

| Interval | Mean | P50 | P99 |
|---|---:|---:|---:|
| Credit acquired → admission | 9.01 | 4.59 | 70.63 |
| Admission → DATA submit | 96.92 | 63.81 | 448.92 |
| DATA submit → observed CQE | 179.15 | 157.16 | 639.19 |
| Observed CQE → contiguous ready prefix | 290.27 | 264.28 | 791.38 |
| Ready → group selection | 9.47 | 6.18 | 49.18 |
| Publication → waker invocation | 30.80 | 28.75 | 78.13 |
| Waker invocation → waiter poll | 283.60 | 243.51 | 910.37 |
| Poll → WAL wait returns | 1.49 | 0.72 | 20.79 |

The largest part of admission to submission was entering the enqueue
function to worker acceptance (62.49 µs). This includes time spent entering
the queue. CQE to ready includes ordered prefix advancement and overlap
with the previous cycle. Wake to poll includes the wake call and runtime
handoff. Wrapping the waiter's `Waker` in `WakeStamp` (`instrument.py`)
alters `will_wake()` comparisons (each wrapper creates a new `Arc`),
which may cause extra waker registrations and allocations on re-polls;
together with timestamp lookups, this perturbs scheduling. In addition,
the `poll` timestamp overwrites its slot on every poll while the waiter
is registered (`this.id.is_some()`), so `Waker invocation → waiter poll`
records the last written poll time rather than strictly the first poll
after wakeup. Neither
this interval nor the CQE-to-ready interval alone proves saturation.
No kernel completion timestamps were collected. These short bench runs
cannot establish sustained throughput or the effect of changing defaults.

### Capture integrity

Both result archives remain local. The checked-in inputs exclude host and
cloud identifiers. SHA-256 values for the new capture are listed below.

```text
ab902c0255b45c4cbc5749b8c0bf2618b524707661e8d4ed0280700c9d86149f  capture.tgz
f70ad5a0ee40e1bc34e5119ce72ed8918723eae7fa5efa0a1c539d89b16a7b54  probe
71a8cc53d4c7a15ad8b6667bc6f216c2e9ca07c31b1a248ae2b1a3490aaba1e9  sample
6ad23b7ea178ae33d8b34541b9768ca492b9b744bfa6fc346af159e29f2a527e  results/probe.patch
```

## Next measurements

Keep concurrency and storage fixed. Correlate worker CPU, ppoll, DATA completions,
publish cleanup and wake dispatch with the two intervals above. Match kernel
completion events to worker observations by ring, user data and submit generation.
For rotation tests, key samples by segment incarnation and ticket and count
unmatched or dropped events separately. This probe is limited to one segment.

## Reproduce the analysis

Run `python3 analyze.py` here with Python 3.11 or later. It reads the neighboring
[phase two diagnostic index](../rfc-039-i763-z3-phase2-20261219/diagnostic.csv)
and [inputs](inputs/). JSON files contain only the counters used for this
analysis and related trace quality checks. The gzip files contain raw numeric
timestamps in nanoseconds relative to each process's monotonic clock.
[extract.py](extract.py) recreates these inputs from the two private archive
trees with `python3 extract.py OLD_RESULTS NEW_RESULTS FRESH_OUTPUT_DIR`.
Compare decompressed CSV content if gzip headers differ between Python versions.

### Collect new diagnostic samples

The [capture driver](capture.py) reads the [base command](config.json) and
overrides the binary, database path, operation count, and client sampling.
It removes the no-cleanup option. Both binaries use the bench feature. Only
the second includes [ticket instrumentation](instrument.py). It uses a fixed
in-memory array indexed by segment-local ticket divided by eight and records
tickets congruent to 3 modulo 8. The probe is specific to this 49,152-put
single-segment workload. Do not reuse it for longer runs or segment rotation.

Use a clean disposable directory on a prepared Linux host with CPUs 0–15,
taskset, io_uring, the pinned nightly and a dedicated empty writable ext4
volume mounted at `/mnt/p2single`. The Z3 setup used the same single-drive
linear mapping as phase two. Copy capture.py, instrument.py, config.json
and verify.py into the directory. Set REPO to an absolute path to the checkout
and DEVICE to the verified backing NVMe device name for diskstats.

```bash
set -euo pipefail
mkdir src results
python3 -c 'import json; print(json.load(open("config.json"))["sha"])' >sha
cp sha config.json capture.py instrument.py results/
printf '%s\n' "${DEVICE:?}" >results/disks
git -C "${REPO:?}" archive "$(cat sha)" | tar -x -C src
export CARGO_TARGET_DIR="$PWD/target"
build_probe() {
  (cd src && cargo build --locked --release --features bench --bin write-perf)
  cp "$CARGO_TARGET_DIR/release/write-perf" "$1"
}
build_probe probe
python3 instrument.py
build_probe sample
git clone --no-checkout --local "$REPO" repo
git -C repo checkout --detach "$(cat sha)"
cp -r src/kv-engine/src/. repo/kv-engine/src/
git -C repo diff --no-ext-diff --no-textconv --full-index --binary >results/probe.patch
test -s results/probe.patch
sha256sum probe sample results/probe.patch >results/binaries.sha256
python3 capture.py
sha256sum -c capture.sha256
python3 verify.py
```
