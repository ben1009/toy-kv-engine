# durability-perf

One invocation runs one cell of [RFC 037](../../../../rfcs/037-native-async-durability-primitives.md).
Use a dedicated Linux scratch filesystem with O_TMPFILE, O_DIRECT, STATX_DIOALIGN
and FIEMAP support. The tool requires an existing directory. It allocates an
unnamed file and closes it at exit. Allow space for the requested volume plus
1 MiB of disjoint warm-up. Each invocation writes the volume again during
initialization unless --unwritten is selected.

Example for an approved test host

```sh
cargo build --release -p kv-engine --features bench --bin durability-perf
target/release/durability-perf --dir "$SCRATCH" --arm b --qd 4 --group-kib 16 --mib 1024
```

| Arm | Issuer | Completion |
| --- | --- | --- |
| a | QD blocking workers sharing one file | full positional write then successful fdatasync |
| b | one io_uring issuer | full WRITE CQE then successful DATASYNC FSYNC CQE |
| c | same io_uring issuer | full WRITE CQE with RWF_DSYNC requested |

QD is the upper bound on live groups (1, 2, 4, 8 or 16). Each group is one
4 or 16 KiB write. The default is 16 KiB and 1024 MiB measured. The same
offset-derived payload and checksum are regenerated for full direct readback.
The warm-up exercises the selected primitive and validates its results before
measurement. FIEMAP checks the entire measured range after warm-up.
Use --unwritten only for the separate first-write study. No matrix or promotion
decision runs automatically.

## Reading a result

A successful cell emits one JSON object. Errors terminate the cell with a
nonzero exit code and diagnostics on stderr. Keep the command, build hash,
affinity, filesystem, kernel, device metadata and exit status with the output.

- Throughput spans first issue to last observed durable completion. This includes
  refill work. Per-group latency (`durable_ns`) starts after preparing that
  group's buffer (and after any open-loop pacer wait), before the syscall or SQ
  enqueue. When `--target-mib-per-sec` is set, open-loop arrival scheduling
  records `queue_ns` (issue minus scheduled time), `end_to_end_ns` (durable
  completion minus scheduled time), `scheduled_elapsed_seconds`,
  `scheduled_durable_mib_per_sec`, and pacer wait accounting (`pacer_spin_ns`,
  `pacer_sleep_ns`, `pacer_timeout_count`) while preserving the sliding window
  and out-of-order completion. Percentiles use nearest rank across all groups.
  B sync time includes dispatch after observing the write CQE.
- Mean group depth is summed issue-to-completion time divided by elapsed time.
  The ring peak counts accepted SQEs awaiting CQE consumption. Neither metric
  measures device queue depth. Arm A has no SQE count.
- `submit_syscalls`, `wait_syscalls`, and `submitted_sqes` record the exact
  `io_uring` submission/wait syscall counts and accepted SQE count for Arms B
  and C (null for Arm A).
- CPU deltas bracket the issuing loop and include coordination. Process CPU
  (`CLOCK_PROCESS_CPUTIME_ID`, plus `getrusage` user/system breakdown
  `process_user_seconds_per_gib` and `process_sys_seconds_per_gib`),
  `/proc/schedstat` nanosecond runqueue CPU (`host_sched_cpu_seconds_per_gib`,
  with `host_sched_cpu_status`: `"ok"`, `"below_process"`, or `"unavailable"`),
  and `/proc/stat` tick-sampled `host_busy_seconds_per_gib` are separate views.
  `host_stat_below_process` flags runs where `/proc/stat` reports less CPU than
  process CPU.
- No fallback path is implemented. Unsupported operations fail. Success alone
  cannot rule out internal filesystem fallback or establish power-loss safety.
  Obtain io-wq and JBD2 CPU attribution, block events and actual hardware depth
  in separate diagnostic passes before applying the RFC gates.

## Sliding window diagnostics

B and C share the same event loop and support `--submit-mode immediate|cq-batch`
(default `immediate`):

- `immediate` (used for the initial RFC 037 M1 matrix): submits each SQE as
  soon as it is staged.
- `cq-batch` (for sensitivity checks if Arm C passes the initial gates): drains
  all currently ready CQEs without waiting to accumulate completions, then
  submits their generated SQEs together. It introduces no batch barrier.

After the initial fill, each observed CQE triggers its sync or replacement
submission without waiting for slow predecessors. A B write keeps its slot
until sync succeeds. Any terminal success can release its own buffer
immediately. An error stops refill and drains remaining in-flight CQEs.

The benchmark reconstructs metrics.window after timing from ticket IDs,
worker or slot IDs and timestamps. Ratios range from zero to one.

- completion_distance counts lower ticket IDs still incomplete at observed
  durable completion. ooo_completion_ratio counts the fraction with positive
  distance. A assigns IDs before payload preparation, so worker scheduling
  can also reorder tickets. Ties follow CQ consumption order for B and C.
- mean_group_depth in metrics is achieved group QD. qd_full_ns and
  qd_full_ratio measure time at configured group QD including ramp and drain
  in the denominator.
- completion_to_refill_ns spans terminal completion observation to next issue
  on that slot, including buffer preparation. It excludes slots without reuse.
  An empty distribution reports count zero.
- fifo_hol_wait_ns models how long each completed group would have waited
  for all earlier tickets under FIFO retirement. The benchmark imposes no
  such wait. In-order completions contribute zeros.

Pass --device nvme0n1 for a whole device or repeat for distinct physical
members of a stripe. Avoid counting both a logical device and its members.
Without this option device_write_qd_estimate is null. Each member reports
the delta of [Linux block statistics field 8](https://docs.kernel.org/admin-guide/iostats.html)
divided by elapsed milliseconds around the measured loop. The sum estimates
block-layer write depth. Counter resolution, boundary requests and unrelated
traffic affect it. Confirm NVMe execution and flush behavior with traces.
