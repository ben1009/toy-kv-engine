# RFC 039 M7b.3 credit concurrency tests

Run the Safety job locally from the workspace root:

```sh
RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=2 cargo test -p kv-engine --lib --features async-admission loom_tests
```

Keep the test filter. The instrumented coordinator must be constructed inside
a Loom model. Omit LOOM_MAX_PREEMPTIONS to explore without the CI preemption
bound. Run ordinary credit tests separately with
`cargo nextest run --workspace --all-features --lib credit`.

The tests call the production packed CAS, async poll, cancellation, release,
close and poison paths. They check capacity, exact final accounting, wake
delivery before a pending future is polled again, and rejection after a
terminal transition. A reservation overlapping close may succeed if it
linearizes first. The blocking acquisition only seeds capacity before racing.

A Loom mutex mirrors the coordinator state lock on these paths. It must be
acquired before the native lock and released before invoking wakers. New
concurrent paths that touch this state must use the same instrumentation.
The credit models exclude blocking condvar waits, executor scheduling, disk I/O,
ticket progress and MVCC.

[Loom's SeqCst limitation](https://github.com/tokio-rs/loom#unsupported-features)
allows the releasing thread to miss registration while the registering thread
misses release. Production orders both pairs with SeqCst. The two model-only
fences represent that ordering. Review them whenever the production orderings
change. To check sensitivity, temporarily skip notification immediately after
releasing the credit in WalV8AsyncResourceCredit::drop. The registration test
should fail with "lost wakeup". Restore notification before running the suite.

## M7b.4 ordered admission experiment

Default builds retain the blocking sequencer from `5b942fb4` (#748).
The `async-admission` Cargo feature enables a shared sequencer for synchronous
and asynchronous writers. Native Async V8 point puts use the asynchronous
entry point with WorkerLocal durability. Segment and batch writes keep
their existing submission paths. All writers use the same ownership gate
in the experimental build.

An acquire CAS and release RMW handle uncontended ownership without
locking the queue. A waiter sets the queued bit while observing ownership
in one atomic operation under the queue lock. Unlock wakes the head outside
the lock. Up to two running writers may pass each head while it is waiting
to run. After that, only the head can acquire until it accepts or cancels.
This bounds overtaking, assuming the runtime eventually polls a woken task.
A head that loses ownership rearms its wake. Cancellation advances the queue.
Loom checks mutual exclusion, registration, wake delivery, cancellation,
bounded bypass and mixed synchronous/asynchronous handoff.

The native task owns the batch across suspension. The prepared stream borrows
that batch. Credit and the preparation permit bound retained memory. While
still leased, a contended point moves its buffer and source-spool reservation
into a registry on the memtable gate, then releases the lease. Sealing revokes
those resources under the exclusive gate before retiring the source owner.
Cancellation also removes the registry entry. A writer that wins ownership
tries to reacquire a lease and validates the memtable before assigning a
timestamp. If maintenance has the gate, the writer relinquishes ownership,
awaits the gate and rejoins without rebuilding the point. A replaced memtable
or a revoked reservation requires fresh credit and preparation.

After ordered admission the writer releases the sequencer and preparation
permit before encoding and DATA submission. No await separates timestamp
reservation from installing the admitted commit guard. Ready extents and successful spool reservations
stay inline. Spool reclamation and pending extent preparation share one
additional blocking slot per executor, independent of general slots that
maintenance may hold while draining leases. The closure owns the lease
through I/O even if the task is cancelled. Cancellation during extent
preparation poisons the assigned commit. Short coordinator locks remain.

Under source-spool pressure the worker takes ownership of the preallocated
buffer and its resource credit together. On success it returns the reserved
resources and credit to the point. Dropping the awaiting task leaves both
with the worker through reclamation.

Reclamation serializes with physical extent preparation. While holding the
coordinator and allocator locks it lowers the prepared watermark to at most
the current allocation tail, protecting all assigned DATA and FRONTIER
ranges. It then drops those locks and the extent metadata lock before
truncating and syncing. A new assignment may proceed during sync. Its
suffix cannot become ready until preparation resumes. After sync the
worker checks the watermark and releases only remaining slack charges.
A failed truncate or sync retains the charge.

The ordinary test `cancelled_spool_reclaim_keeps_credit_and_unlocks_coordinator`
pauses between truncate and sync, cancels the waiting task, admits a second
point and checks that the second write can finish after reclamation.

### Promotion criteria

Run paired, counterbalanced Release builds on the same GCP host against
`5b942fb4`. Hold the Native Async durability configuration, workload seeds,
CPU placement and storage layout fixed. Include Point1, Async C32/C64/C128
at W128 P16, Batch16, and Mixed Point/Batch. Report paired differences and
dispersion. Repeat inconclusive pairs. Keep diagnostic runs separate.

- Reject reproducible TPS regressions, increases in CPU/put or P99, material
  P99.9 degradation, lower I/O queue depth, or writer starvation.
- Require one preparation per successful point in steady state and no
  increase in executor dispatches. Check rotation separately.
- For both arms compute CPU microseconds per put from total process user and
  system milliseconds times 1,000 divided by inserted entries. The new
  harness emits `process_cpu_us_per_put` for WAL workloads.
- Use the `bench` diagnostic build to inspect `native_point_preparations_per_put`,
  `native_point_queued`, `native_point_sequencer_ns`, `native_point_rotation_retries`,
  `native_point_dispatches`, and the executor acquisition and WAL depth metrics.

For diagnostic comparisons build this revision with and without
`async-admission`. The original baseline lacks the new counters. Count
preparation attempts after batch construction and time sequencer acquisition
through usable ownership, including parking and lease reacquisition. Queue
entries apply only to the experimental path. General executor occupancy
excludes the dedicated WAL slot. Point dispatches count either type of slot
after acquisition. Use the original baseline for qualification.

No performance qualification has been recorded. Keep the default mutex if
the experiment does not beat the baseline and revisit admission with M7c.
