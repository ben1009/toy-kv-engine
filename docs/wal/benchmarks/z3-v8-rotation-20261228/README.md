# V8 rotation and C1024 tail latency on Z3

All 13,870 operations over 50 ms intersected a closed admission gate during
rotation. Each of the ten 1 GiB rotations coincided with exactly one concurrency
window's worth of slow requests on average. The short control never rotated.
This supports the threshold explanation for #916 at C1024. Other concurrency
levels and the original 1-in-10 sampling were not retested.

## Design and results

One diagnostic binary from #914 at `46773341b77cb54fc9b7d75e220e4ea3f15ec255`
with the adjacent patch, locked release build without default features.
Five interleaved rounds on one z3-highmem-16-highlssd, CPUs 0–15, one
local NVMe (/dev/nvme1n1, ext4 rw,noatime), V8 parallel wal_async_point,
hard links, C1024 W512 P4 T12, 1 KiB values, no warmup. The CLI and engine
limit segments to 1 GiB, so B is a shorter exposure control in place of 4 GiB.
Its quantiles and throughput have different time and startup exposure.
Instrumentation includes per-operation timing and synchronous stage markers.
These are diagnostic results only.

| Arm | Segment / seconds | Rotations per run | Mean TPS | P99.9 ms | P99.99 ms | Worst max ms | >50 ms / started | MiB/s | Avg QD |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 1 GiB / 6 | 2 | 277364 | 85.08 | 90.30 | 98.64 | 10240 / 8327171 | 776.8 | 2.81 |
| B | 1 GiB / 1 | 0 | 297854 | 6.21 | 7.04 | 9.40 | 0 / 1495697 | 655.5 | 1.01 |
| C | 512 MiB / 6 | 4 | 267551 | 47.91 | 52.19 | 57.59 | 3630 / 8032867 | 877.2 | 3.72 |

Quantiles are means of run quantiles, P99.99 uses nearest rank. Counts include
operations started in the window that completed during drain. A recorded
2048 slow requests in every run, about 0.123% overall, enough to cross P99.9.
C ranged from 358 to 1863. Overlap means request start before reopening and
completion after closure. This does not attribute every nanosecond to the gate.

## Mean wall time per rotation

| Interval (ms) | A (10) | C (20) |
|---|---:|---:|
| Closed to open | 82.832 | 42.979 |
| Drain | 0.616 | 1.251 |
| Old WAL sync | 0.007 | 0.006 |
| Seal preparation including join and finish | 22.514 | 10.468 |
| Prepared to first manifest call | 20.031 | 10.263 |
| First manifest call | 0.212 | 0.217 |
| Sidecar install | 14.514 | 7.465 |
| After install to second manifest call | 22.265 | 10.789 |
| Second manifest call | 0.233 | 0.207 |
| Successor installation including switch | 1.725 | 1.726 |

Selected intervals omit small gaps. New WAL creation alone averaged 1.224 ms
in A and 1.191 ms in C. Precreation has limited scope here. Halving segment
size roughly halved each pause but doubled the frequency.

Prioritize the two intervals before manifest persistence. The first hashes
prepared.encoded_bytes() with SHA-256. The second includes another SHA-256
over self.bytes in take_verified_live_seal(). Both include additional work,
so their combined 42.30 ms in A is not a measured hashing cost. Time the
digest calls separately and check whether immutable byte identity allows
safe reuse without weakening installation verification. Seal finish alone
also averaged 22.004 ms in A. Preserve recovery and manifest ordering.

## Verification

Run `python3 stages.py` here to recompute means. events.json records monotonic
nanoseconds per process. tails.csv carries all-request totals and interval
matches from stderr. segments.json records remaining WALs after each run.
Use run_rot_ab_z3.py on a fresh disposable benchmark host with rot.patch
alongside and both SHA arguments set to the same source above. The runner
checks the full-index diff hash. builds.json records patch and binary hashes.

Local raw archive rot.tgz SHA-256
`c161085665bd5f76db763c38b64751dbeb60dccc3991a65b1c84656f709109a2`.
Verified checksum twice, successful remote exit, 15/15 planned IDs, matching
results and metadata, sample totals, slow counts and recomputed CSV fields.
Raw logs remain outside git. The local 512 MiB smoke passed. A separate local
256 MiB smoke attempt on `/tmp` (`tmpfs` mounted with `usrquota`) ended with a
poisoned coordinator; a follow-up check on 2026-12-28 traced this to `/tmp`'s
per-user quota (`622.094 MiB` / `652,312,576 B` writable headroom remaining
despite `df` reporting `~6.86 GiB` global free), where both `posix_fallocate`
and 4 KiB `write` fail with `EDQUOT` (`errno 122`). The same 256 MiB rotation
workload failed `0/3` on `/tmp` (`min_free` dropped by exactly `652 MB`,
surfacing `v8 Parallel coordinator/WAL is poisoned` without printing the inner
worker message in that build) and passed `3/3` on `/dev/shm` (`~31.2 GiB` free,
consuming `5.28–8.99 GB` peak, `rc=0`, `flags=1`). Under Linux
`shmem_file_write_iter -> generic_perform_write`, hitting `-EDQUOT` mid-write
returns the already-copied prefix as a short write instead of the error code
(consistent with the earlier `20480` of `24576` B `IORING_OP_WRITEV` report),
confirming no engine or `io_uring` defect. The worker's fail-closed short-write
check is kept unchanged.

Preflight passed under the 45 minute / USD 2 estimate guard. From apply
start at 00:51:44 UTC to cleanup verification at 00:59:04 UTC on 2026-12-28,
the elapsed interval at USD 2.60/hour models about USD 0.32 before rounding
or extras. Actual billing was not checked. Terraform state was empty and
fresh inventories confirmed no experiment instance, disk, firewall rule,
VPC, subnet or route remained.
