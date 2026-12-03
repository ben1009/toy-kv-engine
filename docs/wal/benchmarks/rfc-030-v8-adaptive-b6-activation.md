# RFC 030 B6 Adaptive Worker activation

Run only Batch64 with eight writers and four calls per writer. Use a fresh
database per run, the V8 candidate profile, and the same C4 Local SSD host for
ten trials of Worker, Cold Adaptive, and Warm Adaptive. Rotate arm order within
trials. Collect instrumented Adaptive runs separately from the 30 scored runs.

```sh
cargo build --locked --release --no-default-features --features bench --bin phase-change-bench
TOYKV_WAL_V8_PROFILE=candidate TOYKV_WAL_V8_DATA_BACKEND=adaptive \
  target/release/phase-change-bench "$fresh_path" batch64 --qualification-format v8 \
  --burst-writers 8 --burst-calls-per-writer 4 \
  --expected-v8-data-backend adaptive --activation-arm warm
```

For Cold Adaptive use `--activation-arm cold`. For Worker use
`--activation-arm worker` and set both backend selectors to `worker`. Run the
Adaptive diagnostic arms with `TOYKV_WAL_V8_ADAPTIVE_DIAG=1` and
`--activation-diagnostics`.

The Warm arm issues a seed Batch64 and enough Point puts for natural demotion
before the timed initial Point1 phase. The harness checks `SoloIdle` and
an initialized Worker immediately before release. Cold Adaptive must reach
the same lifecycle without a Worker. The JSON records both checks and the
warm-up write count. Warm-up changes the write history and WAL offset, so
Cold versus Warm estimates the effect of reusing a Worker under this workload.

## Clock boundaries

Activation timestamps use the start of the corresponding generation as their
origin unless a row defines its own interval. Warm-up and measured activation
have separate generations. These intervals can overlap.

| Field | Measurement |
|---|---|
| `worker_init_lock_wait_ns` | Per caller, immediately before acquiring the initializer mutex until acquisition |
| `rebase_lock_wait_ns` | Per caller, immediately before acquiring that mutex in the rebase path until acquisition |
| `worker_spawn_ns` | Entry to return of lazy spawn, including the worker startup acknowledgement and io_uring setup |
| `worker_ready_ns` | From generation start to publication of Worker resources, zero when already ready |
| `solo_drain_wait_ns` | From generation start to release of the outstanding Solo owner, zero when already drained |
| `rebase_rpc_ns` | Cursor rebase call through acknowledgement |
| `activation_total_ns` | From generation start to Parallel admission publication |
| `first_parallel_submit_ns` | From generation start until the first DATA group is accepted by the Worker client |
| `activation_waiters` | Count of callers issued a wait handle for this generation |
| `demotion_ns` | From generation start until the transition back to `SoloIdle` |

The first submission timestamp is at the userspace Worker interface. Kernel
submission and I/O completion require separate instrumentation. Use scored
per-writer prefix latencies and the first 200 Point puts to compare the
externally visible transitions.
