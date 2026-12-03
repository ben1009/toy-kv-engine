# RFC 030 B4 Round-3 phase-change diagnostic

Run five fresh databases per burst type. Each database stays open for
Point1 → burst → Point1 → burst → Point1. Point1 writes 5,000 entries before
the first burst and 10,200 after each burst. Point8 uses eight writers with
3,000 puts each. Batch64 uses eight writers with 50 batches of 64 entries
each. All entries have distinct keys and 1 KiB values.

Both bursts fit in a 1 GiB WAL segment with a 5 GiB PITR spool allowance.
The second burst makes Round 2's 256 MiB segment limit too small for Point8.
The harness checks that the WAL file set stays the same and that no SSTs
appear during the measured phases.

Build and run from the source under test. The runner enables instrumentation
through the `bench` feature and `TOYKV_WAL_V8_ADAPTIVE_DIAG=1`. For the
reported GCP configuration, place both output paths on the mounted Local SSD.

```sh
cargo build --locked --release --features bench --bin phase-change-bench
python3 scripts/rfc030-phase-change.py run target/release/phase-change-bench \
  /mnt/test-ssd/work/b4-r3-dbs /mnt/test-ssd/results/b4-r3 \
  --source-commit "$source_commit" --source-patch-sha256 "$source_patch_sha256"
python3 scripts/rfc030-phase-change.py verify /mnt/test-ssd/results/b4-r3
```

Use a fresh work path and result path for each invocation. When using an
experimental patch, retain it with the result archive and record its SHA-256.
Generate the patch using `git diff --no-ext-diff --no-textconv --full-index --binary`
and include newly added source files. The Round-3 archive uses base
`8048e6040c5cba8fb689cd50d4235b468f9f35ee` with the retained diagnostics patch.

Point phases default to 200-put windows. The runner also accepts 500. Every
window and the two burst phases record elapsed wall time, process CPU per
entry, voluntary and involuntary context switches, and before/after WAL state.
Path counts cover successful durable WAL calls. A Batch64 call contributes
one to its path counter and 64 to the put denominator. The harness checks
that the path deltas account for every completed call.

Returned-to-Point1 windows are flagged when throughput is below 90% of that
run's initial Point1 throughput or CPU exceeds 30 µs per put. The recovery
window containing the demotion can include expected Parallel writes. The
before/after snapshots show whether Parallel persists after that window and
which quiescence or eligibility checks rejected demotion. The rebase timers
measure the worker cursor RPC through its ACK. The generation and burst
windows show whether the second activation actually exercised that RPC.

## GCP results

All 10 scheduled runs completed. The checked archive is
`bench-results/b4-adaptive-r3/b4-r3.tar.gz` (SHA-256
`a61656005502c288c650b9cfbb0c4dab4554fcbd19ddc71f254ee6db1e49c57e`).
The diagnostics patch SHA-256 is
`48874a3018d6f37a318c4a1f364febd5f904c59b6bb6e2c7ba8e80df455d9d78`.
The guest used `c4-standard-16-lssd` in `us-central1-c`, Ubuntu kernel
`7.0.0-1018-gcp`, and ext4 on two bundled 375 GiB NVMe Local SSDs in RAID0.
Every run observed V8 Candidate Target8, Cursor direct completion, direct DATA
and FRONTIER writes, and a buffered sync handle. No SST flush or WAL rotation
was observed.

The comparison below drops the first 200 puts after each burst, matching
the Round-2 Phase 3b convention. Six of 20 recovery phases remained below 90%
of their own baseline. The other 14 reached 97.4%–109.7%.

| Run | Return to Point1 | Throughput recovery | Initial CPU/put | Recovery CPU/put |
| --- | ---: | ---: | ---: | ---: |
| Batch64 2 | First | 41.4% | 22.15 µs | 36.68 µs |
| Batch64 2 | Second | 44.4% | 22.15 µs | 35.30 µs |
| Batch64 4 | First | 45.0% | 21.98 µs | 35.96 µs |
| Point8 4 | First | 45.7% | 22.02 µs | 35.02 µs |
| Point8 5 | First | 43.8% | 22.66 µs | 41.24 µs |
| Point8 5 | Second | 45.9% | 22.66 µs | 36.05 µs |

All 20 automatic demotions completed in the first recovery window. The first
window contained 54–64 Parallel writes, and each subsequent 10,000-put recovery
phase contained zero. Each run activated generation 2 and executed one sticky
worker rebase, with worker cursor RPC times of 23.5–294.1 µs. Four of the six
severe phases followed the first burst, before any rebase. Each severe phase
had 50 flagged post-demotion windows. The median per 200 puts was 604 voluntary
context switches and zero involuntary switches in each severe phase, compared
with about 429 and zero during its initial Point1 phase. The severe regressions
therefore occurred on the SoloDirect path after a successful demotion.

## Extent preparation and syscall attribution

Read the synthetic WALs after close at every 1 MiB boundary, anchored at byte
8,192. For the 10,000-put intervals in the main matrix:

| Recovery class | Phases | DATA at extent boundary | FRONTIER at extent boundary |
| --- | ---: | ---: | ---: |
| Recovered to at least 90% | 14 | 1,094 | 0 |
| Recovered to less than 90% | 6 | 0 | 468 |

The Candidate's Point-only lookahead registers a window policy when the first
DATA range is admitted. If a FRONTIER reaches an unclaimed window first,
durability preparation allocates that window and claims it as
`FallocateOnly`. The next DATA range inherits that policy. Solo Point1
alternates a 4 KiB DATA frame and a 4 KiB FRONTIER. An extent contains 256
frames, so the first-frame parity established by the burst repeats across
subsequent Point1 extents. A new change in DATA/FRONTIER placement can restore
DATA-first alignment, as in the second Point1 return of Batch64 run 4 and
Point8 run 4.

Two separate Batch64 traces on the same VM measured syscall wall time at the
harness's existing `getrusage` window boundaries. Both traces reproduced the
slow, FRONTIER-first path in their second Point1 return.

| Trace | Phase | Recovery | Mean `fdatasync` / put | Main-thread blocking switches in `fdatasync` / 200 puts |
| --- | --- | ---: | ---: | ---: |
| Batch64 1 | Initial Point1 | 100% | 4.25 µs | 4.92 |
| Batch64 1 | Second recovery | 40.9% | 102.49 µs | 200.00 |
| Batch64 2 | Initial Point1 | 100% | 4.64 µs | 4.84 |
| Batch64 2 | Second recovery | 44.6% | 94.65 µs | 200.00 |

Each traced Point1 put issued one `fdatasync`. The additional time inside
that call explains most of the additional wall time per put. The trace
did not resolve the extra process CPU by thread or kernel function.
This mechanism is consistent with the earlier
[ext4 unwritten-extent and JBD2 evidence](rfc-026-v8-unwritten-extent-jbd2-gcp-20261116.md).
The present syscall traces did not measure the kernel's journal wait sites.

The separate trace archive is `bench-results/b4-adaptive-r3/b4-r3-syscalls.tar.gz`
(SHA-256 `f1d91315c6ce4bfba5999b4d9feb00670025aca0986c85f0726e82e021bdc1a7`).
The WAL headers sampled from the 12 completed databases are in
`extent-boundaries.json`, with the extraction script and hashes in the same
local results directory.
