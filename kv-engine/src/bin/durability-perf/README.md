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
  refill work. Per-group latency starts after preparing that group's buffer,
  before the syscall or SQ enqueue. Percentiles use nearest rank across all
  groups. B sync time includes dispatch after observing the write CQE.
- Mean group depth is summed issue-to-completion time divided by elapsed time.
  The ring peak counts accepted SQEs awaiting CQE consumption. Neither metric
  measures device queue depth. Arm A has no SQE count.
- CPU deltas bracket the issuing loop and include coordination. Process CPU and
  host busy seconds per durable GiB are separate views. Host ticks include
  unrelated work. Small smoke cells can fall below tick resolution.
- No fallback path is implemented. Unsupported operations fail. Success alone
  cannot rule out internal filesystem fallback or establish power-loss safety.
  Obtain io-wq and JBD2 CPU attribution, block events and actual hardware depth
  in separate diagnostic passes before applying the RFC gates.
