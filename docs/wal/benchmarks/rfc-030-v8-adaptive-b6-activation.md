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

## GCP results

Tested `9658d797599b1a05ecc7e170063c3323d58558ce` on one
`c4-standard-16-lssd` host in `us-central1-c` with two NVMe Local SSDs in
RAID0 and ext4. The run used an empty source patch. All 30 scored results
passed effective-backend and pre-release state verification. Warm scored
runs wrote 192–384 entries during warm-up.

| Scored arm | Burst puts/s, median | Burst vs Worker, paired median | Initial Point1 puts/s | Initial CPU/put | First 200 vs own initial | Recovery ≥95% |
|---|---:|---:|---:|---:|---:|---:|
| Worker | 322,025 | baseline | 8,367 | 52.26 µs | 65.73% | 4/10 |
| Cold Adaptive | 300,304 | −8.82% | 11,844 | 22.27 µs | 34.42% | 8/10 |
| Warm Adaptive | 310,951 | −5.71% | 12,068 | 22.40 µs | 34.39% | 9/10 |

Warm versus Cold improved burst throughput by a paired median of **5.51%**
with a range of **−18.40% to +41.90%**. Both Adaptive arms missed the
−5% burst guardrail against Worker in this sample.

| Paired delta | Earliest first completion | Median writer first completion | Median writer fourth completion | Last writer fourth completion |
|---|---:|---:|---:|---:|
| Cold vs Worker | +0.355 ms | +0.516 ms | +0.350 ms | +0.597 ms |
| Warm vs Worker | +0.268 ms | +0.586 ms | +0.500 ms | +0.404 ms |
| Warm vs Cold | −0.093 ms | +0.169 ms | +0.264 ms | −0.353 ms |

Each writer's completions use start gate release as their origin. The per-run
writer median summarizes all eight writers before computing the paired change.
Median release-to-first-API times were 18.0, 18.3, and 20.8 µs for Worker, Cold,
and Warm. The largest Warm improvement appeared at the burst tail, while the
typical writer's fourth completion still lagged Worker.

### Independent diagnostics

Three trials per Adaptive arm, with only the scored-workload activation
generation selected per trial. Ranges are in microseconds except for waiters.

| Metric | Cold | Warm |
|---|---:|---:|
| Lazy spawn, including startup acknowledgement | 173–190 | — |
| Cursor rebase RPC | — | 17–164 |
| Activation to Parallel admission | 184–251 | 23–170 |
| Activation to first DATA group accepted | 417–500 | 276–446 |
| Solo owner drain | 0 | 0 |
| Activation waiters | 8 | 3–8 |
| Maximum initializer lock wait per run | 556–864 | — |
| Maximum rebase lock wait per run | — | 19–1,049 |

Cold used the measured time to initialize Worker resources. Warm removed
that initialization interval and performed a cursor rebase. The lock waits
are elapsed times per waiter and may overlap activation or outlast admission
publication. These observations account for a portion of the measured burst
gap and leave the post-publication waiter and submission costs unresolved.
Demotion occurred 50.05–50.29 ms after Parallel admission in all six traces,
which matches the cooldown and explains why immediate Point1 recovery can
remain slow even with an already initialized Worker.

The retained local archive `b6-activation.tar.gz` has SHA-256
`ebc0d279bd231eb6c928ab219491f7c74bba92bc497c4375024b90a12bbe08c7`.
The checksum, plan, completion summaries, and all 36 result/metadata pairs
were verified locally before starting teardown.

Cloud inventory confirmed removal of the VM, boot disk, temporary SSH rule,
egress route, subnet, and VPC.
