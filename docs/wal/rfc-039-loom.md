# RFC 039 M7b.3 credit concurrency tests

Run the Safety job locally from the workspace root:

```sh
RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=2 cargo test -p kv-engine --lib loom_tests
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
The models exclude blocking condvar waits, executor scheduling, disk I/O,
ticket progress and MVCC.

[Loom's SeqCst limitation](https://github.com/tokio-rs/loom#unsupported-features)
allows the releasing thread to miss registration while the registering thread
misses release. Production orders both pairs with SeqCst. The two model-only
fences represent that ordering. Review them whenever the production orderings
change. To check sensitivity, temporarily skip notification immediately after
releasing the credit in WalV8AsyncResourceCredit::drop. The registration test
should fail with "lost wakeup". Restore notification before running the suite.

## M7b.4 native point retries

Native V8 point puts with async credit try the sequencer once after preparing
the buffer and source reservation. On contention the worker returns the
credit, scratch resources, lease and preparation permit before the async task
yields and retries against a fresh memtable snapshot. This can repeat buffer
preparation under sustained contention. The synchronous path still waits.
Once a timestamp is reserved, the ordinary admission and failure paths apply.

The native test `v8_native_busy_sequencer_releases_resources_before_retry`
holds the production sequencer through the failed attempt and checks that the
successful retry advances the timestamp once. The Loom test
`retry_after_busy_sequencer` covers the credit handoff when an existing
waiter cancels during reacquisition. It does not model the sequencer mutex.
The Safety workflow checks each expected model name in the test output.
