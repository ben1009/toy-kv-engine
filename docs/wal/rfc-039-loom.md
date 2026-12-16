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
