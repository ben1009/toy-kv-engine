# P3 credit queue isolation on a single Z3 SSD

[PR #914](https://github.com/ben1009/toy-kv-engine/pull/914) recovered
most of the throughput lost beyond the 512-ticket window. **All nine
oversubscribed Release pairs improved**, with 291,682–303,233 TPS on B.
Retain the split and investigate the C512 cost separately. At the window
boundary B lost 4.08% throughput and P99 increased in all three rounds.
This run provides no evidence for increasing the window or grant limit.

## Uninstrumented Release

A is the direct parent 366508b8 (#913), B is 46773341 (#914).
Each row averages three runs per arm from [runs.csv](runs.csv).
Percentages compare unrounded means. Individual pairs are in round order.

| Writers | TPS A | TPS B | Change | Paired changes (%) | P99 ms A → B | P99.9 ms A → B |
|---:|---:|---:|---:|---|---|---|
| 16 | 76,219 | 76,934 | +0.94% | +1.21, +0.56, +1.05 | 0.463 → 0.462 | 0.726 → 0.663 |
| 512 | 317,308 | 304,367 | −4.08% | +0.43, −5.85, −6.72 | 2.587 → 2.726 | 3.331 → 3.702 |
| 1024 | 178,530 | 296,705 | +66.19% | +63.49, +65.76, +69.23 | 7.492 → 5.055 | 8.405 → 6.089 |
| 2048 | 178,439 | 303,233 | +69.94% | +69.65, +70.71, +69.46 | 13.411 → 8.409 | 14.306 → 9.594 |
| 4096 | 174,151 | 291,682 | +67.49% | +70.04, +57.13, +76.04 | 25.108 → 15.779 | 25.692 → 16.661 |

| Writers | Process µs/op A → B | Worker ns/op A → B | Peak RSS MiB A → B | Device QD A → B |
|---:|---|---|---|---|
| 16 | 35.81 → 35.23 | 7606 → 7644 | 218 → 220 | 1.29 → 1.29 |
| 512 | 34.31 → 35.31 | 2886 → 3017 | 828 → 796 | 1.13 → 1.22 |
| 1024 | 49.51 → 38.02 | 4734 → 3067 | 485 → 781 | 1.25 → 1.03 |
| 2048 | 49.51 → 37.60 | 4748 → 2999 | 491 → 804 | 1.23 → 1.02 |
| 4096 | 50.71 → 39.03 | 4845 → 3126 | 494 → 790 | 1.23 → 1.05 |

Beyond W512, process CPU/op fell 23–24% and worker CPU/op fell 35–37%.
Peak RSS increased **60–64%** while these fixed-duration runs completed
66–70% more operations. Compare equal work before inferring retention.
Worker cost uses sampled thread CPU divided by throughput. Device QD uses
weighted I/O time across the whole command. C4096 P99 still exceeded
C512 P99 by over 5× on B. The throughput recovery does not remove queuing.

## What changed under contention

One separate [diagnostic](diag_counters.json) per arm at each concurrency
below. Wait is sampled wall nanoseconds per sampled acquisition including
uncontended calls. Coordinator measures admission. Credit measures the
queue helper using the same underlying coordinator mutex on A and the
dedicated mutex on B. These are call-site populations and may differ in
frequency. Credit hold fields are unusable because the diagnostic timer
does not follow the returned guard. Grant latency divides grant-to-poll
nanoseconds by grant polls. C512 recorded no credit queue acquisitions
or grants in either diagnostic. Sequencer hold comes from the
`seq_hold_us` field of each `direct_tokio` log line in diag_counters.json.
The mutex sampling histograms are separate.

| Writers | Coordinator wait ns A → B | Credit wait ns A → B | Grant to poll µs A → B | Sequencer hold µs A → B |
|---:|---|---|---|---|
| 512 | 332 → 360 | — | — | 1.90 → 1.77 |
| 1024 | 2013 → 313 | 4269 → 2707 | 90.21 → 89.95 | 3.68 → 1.79 |
| 2048 | 1993 → 337 | 4626 → 2937 | 95.19 → 95.93 | 3.55 → 1.84 |
| 4096 | 1874 → 359 | 4503 → 3022 | 92.28 → 99.00 | 3.67 → 1.86 |

| Writers | Inflight tickets A → B | Frames/DATA SQE A → B | Approx. ops/sync A → B |
|---:|---|---|---|
| 512 | 105 → 109 | 3.28 → 3.49 | 42.72 → 44.44 |
| 1024 | 63 → 127 | 1.78 → 4.67 | 21.69 → 54.11 |
| 2048 | 68 → 118 | 1.87 → 3.94 | 23.24 → 50.28 |
| 4096 | 64 → 113 | 1.75 → 3.77 | 21.99 → 47.35 |

The data support reduced interference between credit traffic and admission.
Grant-to-poll did not consistently improve. Shorter sequencer holds coincided
with denser batches. Event-sampled inflight counts do not measure ready
backlog. Drain boundaries affect ops/sync. Wait intervals overlap and cannot
be added to CPU. At C512 worker cost rose 4.52%, P99 rose 5.37% and P99.9
rose 11.13%. Repeat C512 with longer windows and balanced order before
attributing the loss to a particular instruction or lock. The single
diagnostic per cell cannot explain this regression or predict multi-lane scaling.

## Reproduction

[Plan](plan.json), [runner](run_p3_ab_z3.py), [build hashes](builds.json),
[host](host-metadata.json), [summary](summary.json), [exit](remote-exit.json).
Z3 highmem 16 highlssd, Xeon Platinum 8481C, CPUs 0–15, one Local SSD
at /dev/nvme1n1, ext4 rw,noatime. V8 parallel wal_async_point, 1 KiB,
T12 W512 P4, 1 GiB segment, 2 s without warmup. Sample every tenth
latency. A–B, B–A, A–B. No rotating PITR or 256 B comparison.
Both Release builds used --no-default-features without source patches.
Run the script with --arm-a-sha and --arm-b-sha from the plan and place
[a.patch](a.patch) and [b.patch](b.patch) beside it. Only bench builds
apply the patches. CPU and mutex sampling intervals were 64. The eight
diagnostics replace the usual four diagnostics and four perf runs.

All 38 results and metadata matched the plan and binaries. All CSV fields
were recomputed. All diagnostic start/end CPU snapshots had 21 stages
summing to sampled CPU and zero clock errors. The raw p3.tgz and checksum
are retained off-repo under bench-results/p3-z3-20261228. SHA-256 verified
before teardown:
7701b58ac6787f9896f13a3a8bf9b882f5bc6fdd91c0f5a4d42288f63d36a97f

VM apply started at 2026-12-27T23:32:13Z. By 2026-12-27T23:43:02Z
Terraform state was empty and inventories confirmed removal of the instance,
disk, SSH firewall, VPC, subnet and routes. The VM deadline was 45 minutes
with a USD 2 estimated spend guard. Actual billing was not measured.

### Replay isolation

Use a fresh disposable host or a clean, isolated work and results tree for
each invocation. The archived runner leaves the diagnostic patches applied
in both checkouts, including on build failure. Reusing those directories
will trip its dirty-checkout check. Preserve the original patches for hash
verification. A future measurement of credit hold time would require both
timers to outlive the guarded work and a new diagnostic baseline.
