# P3 at the W512 boundary on Z3

**C512 throughput was flat (+0.16%) in six paired Release rounds.**
The −4.08% throughput change in [the short run](../z3-v8-pr914-p3-ab-20261228/README.md)
did not repeat with longer windows and rotation. C512 P99.9 rose again
(+11.28%, four of six pairs). Keep P3 and the existing limits. Investigate
the tail before drawing latency conclusions about oversubscription.

## Six-second Release results

A is #913 (366508b8), B is #914 (46773341). Arithmetic means of six
runs per arm from [runs.csv](runs.csv). Percent changes compare
unrounded means. Latencies average run percentiles.

| Writers | TPS A → B | Change | P99 ms A → B | P99.9 ms A → B | P99.9 change |
|---:|---|---:|---|---|---:|
| 256 | 263,668 → 264,950 | +0.49% | 1.980 → 1.978 | 4.115 → 4.087 | −0.67% |
| 512 | 288,473 → 288,935 | +0.16% | 3.584 → 3.544 | 6.085 → 6.772 | +11.28% |
| 768 | 179,010 → 281,039 | +57.00% | 6.366 → 4.965 | 9.018 → 7.803 | −13.48% |
| 1024 | 175,150 → 280,448 | +60.12% | 8.255 → 6.250 | 21.832 → 72.868 | +233.77% |

| Writers | Process µs/op A → B | Change | Peak RSS MiB A → B | Highest final WAL ID A → B |
|---:|---|---:|---|---|
| 256 | 39.24 → 39.08 | −0.40% | 1946 → 1939 | 4 → 4 |
| 512 | 38.28 → 37.90 | −0.99% | 2011 → 2012 | 4 → 4 |
| 768 | 50.72 → 40.57 | −20.01% | 1486 → 2033 | 3 → 4 |
| 1024 | 51.52 → 40.72 | −20.96% | 1452 → 2042 | 3 → 4 |

All twelve C768 and C1024 pairs gained throughput and reduced P99. Peak
RSS rose 36.77% and 40.61% respectively while more writes completed.
All 48 worker snapshots were incomplete, so worker CPU/op is unavailable.

## C512 by round

| Round | First | A TPS | B TPS | Change | P99.9 change |
|---:|---|---:|---:|---:|---:|
| 1 | A | 291,601.9 | 285,395.4 | −2.13% | +16.45% |
| 2 | B | 289,484.3 | 289,480.3 | −0.0014% | +29.54% |
| 3 | A | 290,416.3 | 290,128.9 | −0.10% | +5.85% |
| 4 | B | 285,846.6 | 292,149.8 | +2.21% | −2.36% |
| 5 | A | 288,472.9 | 287,613.8 | −0.30% | +22.01% |
| 6 | B | 285,013.4 | 288,843.6 | +1.34% | −0.72% |

Both B wins came when B ran first. P99 fell 1.12% on average and
process CPU/op fell in five pairs. These six rounds cannot rule out a
small cost. The uncontended reservation and atomic release still use the
same CAS and subtraction. Guard drop now checks the pending waiter count
after releasing credit. These runs cannot isolate that branch or cache
layout effects.

## Tail and rotation

At C1024, A had one P99.9 above 70 ms (78.28 ms) and five between
10.26 and 10.81 ms. B had five above 80 ms (83.13–86.22 ms) and one
at 12.07 ms. All six pairs worsened. Averages mask this split.
The [final file lists](segments.json) show the same highest segment ID in
every repetition of each arm and cell. The arms matched at C256 and C512.
At C768 and C1024 B reached one additional segment ID. All rotation retry
counts were zero. Final IDs do not establish rotation timing or the duration
of stalls. The runs cannot separate contention from extra rotation exposure.
A follow-up should align individual latency samples with rotation events
and compare equal work at C1024.

## Reproduction

[Plan](plan.json), [runner](run_bound_ab_z3.py), [builds](builds.json),
[host](host-metadata.json), [summary](summary.json), [remote exit](remote-exit.json).
Use fresh work and result directories and the two full SHAs in the plan.
Single Z3 highmem 16 highlssd, CPUs 0–15, one Local SSD /dev/nvme1n1,
ext4 rw,noatime. V8 parallel wal_async_point, 1 KiB, T12 W512 P4,
64 unclaimed grants, 1 GiB segment, 2 GiB target SST. Both commits used
locked Release builds with --no-default-features and no patches.
Each round ran ascending concurrency, alternating which arm ran first.
No warmup. Sample every tenth latency. Compared with #915, the window
grew from two to six seconds and archive transfer was explicitly set to
hard links. The runner recorded WAL names and sizes after process exit
before deleting each database. Compare arms within this experiment.

All 48 results and metadata matched the plan and build hashes. All CSV
fields were recomputed. The raw archive and checksum remain off-repo
under bench-results/bound-z3-20261228. Verified bound.tgz SHA-256
`b5001b180cbeeec89324f4bf12cb42a137d6fef19c10d6a7c45f83f4d3a96373`
before teardown.

VM apply started at 2026-12-28T00:00:49Z. By 2026-12-28T00:14:12Z, Terraform
state was empty. Inventory checks confirmed removal of the instance, disk,
SSH rule, subnet, network and routes. The deadline was 45 minutes with
a USD 2 estimated spend guard. Actual billing was not measured.
