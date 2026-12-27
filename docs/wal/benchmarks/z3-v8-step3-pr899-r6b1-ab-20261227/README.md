# R6b-1 linked FRONTIER and DATASYNC on one Z3 SSD

**Keep LINK off by default.** [PR #899](https://github.com/ben1009/toy-kv-engine/pull/899)
reduced successful worker submit calls per operation in the diagnostic runs.
High-concurrency throughput and worker CPU cost showed no consistent improvement.
C16 throughput and P99 improved in all three pairs, but P99.9 worsened in all three.

## Release results

A and B used the same uninstrumented release executable at
`b0a3d03cdddaf97406bb598a7a26a79c991e7ca1`. Only
`TOYKV_WAL_V8_LINK_FRONTIER_SYNC` changed from 0 to 1 within each pair.
No DEFER_TASKRUN. Each cell ran A/B, B/A, A/B. Percentages compare arithmetic
means across three runs. Latencies are means of run percentiles, not pooled percentiles.

| Cell | A TPS | B TPS | TPS Δ | Paired TPS Δ (%) | Worker ns/op A → B | P99 ms A → B | P99.9 ms A → B |
|---|---:|---:|---:|---|---|---|---|
| C512 1 KiB T12 | 265,208 | 265,544 | +0.13% | +2.63, −2.31, +0.08 | 3429 → 3425 | 4.2815 → 4.2067 | 5.7523 → 5.4463 |
| C512 256 B T12 | 299,886 | 294,800 | −1.70% | +1.33, +1.68, −7.75 | 3076 → 3142 | 3.6536 → 3.6211 | 4.9653 → 4.7835 |
| C512 1 KiB T8 | 242,498 | 241,244 | −0.52% | −1.10, +0.29, −0.73 | 3682 → 3676 | 4.5401 → 4.4613 | 5.7881 → 5.5447 |
| C16 1 KiB T8 | 70,082 | 71,578 | +2.13% | +1.56, +2.40, +2.44 | 8333 → 8218 | 0.5043 → 0.4876 | 0.6793 → 0.7172 |
| PITR C512 1 KiB T8 | 226,515 | 227,122 | +0.27% | +0.87, +0.52, −0.58 | omitted | 5.4774 → 5.4342 | 38.9528 → 39.3201 |

- C16 P99 fell 3.31%, while P99.9 rose 5.57% (+8.54%, +3.91%, +4.42%).
  B maxima were 0.763, 1.551 and 6.047 ms. A maxima were 0.835, 0.870 and 1.208 ms.
- The third 256 B pair drives the mean loss. Worker ns/op rose 9.11% in that pair.
  Three short pairs cannot distinguish a recurring regression from run variance.
- C512 1 KiB T12 P99.9 fell in all pairs (mean −5.32%). Worker ns/op fell just 0.10%.
  Rotation can make PITR worker snapshots incomplete, so exclude PITR worker CPU.

## Submission and grouping

One separate bench run per arm and payload at C512 T12, CPU sampling every 64
loops. The isolated bench patch counts successful submit returns at
`mark_submitted_prefix`. Interrupted attempts and kernel wakeups are outside this count.
Rates use measured operations. Tickets/sync uses deltas of packed tickets plus
solo frames divided by fsync SQEs for these single-frame point workloads.
Counter snapshots may include drain work outside the throughput interval.

| Payload | Arm | Ops | Calls | Calls/1k | Linked/total syncs | Syncs/1k | Tickets/sync | DATA SQEs/1k | Frames/SQE |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 KiB | A | 473760 | 79973 | 168.805 | 0/12029 | 25.390 | 39.4652 | 118.100 | 2.9624 |
| 1 KiB | B | 470794 | 67008 | 142.330 | 14001/14001 | 29.739 | 33.6962 | 112.695 | 3.0998 |
| 256 B | A | 518660 | 98861 | 190.608 | 0/13832 | 26.669 | 37.5570 | 137.288 | 1.2011 |
| 256 B | B | 501504 | 88686 | 176.840 | 15105/15105 | 30.119 | 33.2628 | 146.739 | 1.1802 |

Successful submissions/1k fell 15.7% and 7.2%, while syncs/1k rose 17.1%
and 12.9%. Sampled worker CPU shares for ring submit, completion and durability
changed from 10.05/7.84/9.30% to 9.10/7.11/11.14% at 1 KiB and from
10.16/7.11/10.19% to 9.06/6.48/11.95% at 256 B. Smaller commit groups may
offset submission savings. These samples cannot establish causality or measure
device service times. Keep the next DEFER_TASKRUN comparison independent with LINK off.

## Reproduction and verification

- Z3 highmem 16 highlssd, Xeon Platinum 8481C, CPUs 0–15. One Local NVMe
  `/dev/nvme1n1`, ext4 rw,noatime. See [host metadata](host-metadata.json).
- V8 parallel packed WAL, W512, P4, writev 16. Pure WAL measured 2 s without
  warmup, 1 GiB segments. PITR used 2 s warmup, 10 s measured, 512 MiB
  segments and hard links. See [plan](plan.json) and [build hashes](builds.json).
- 30 release, 4 diagnostic and 4 perf runs. All [CSV](runs.csv) fields matched
  recomputation. Both perf reports succeeded and were nonempty for all four
  runs with zero reported lost samples. Perf runs are excluded from scoring.
  All diagnostic WAL snapshots were stable, clock errors zero and all 21 stage
  sums matched total sampled CPU. See [raw counters](diag_counters.json).
- Verified all 38 result and metadata pairs, [summary](summary.json) and
  [remote exit](remote-exit.json) before teardown. Retained off-repo archive
  `r6b1.tgz` SHA-256 `90bf66451273c0521158e4df9ac9db4c17f6f660febc357a08bdb13dbacc3e68`
  with checksum, perf reports and bench patch. The runner, expected plan,
  verification and analysis scripts are retained alongside the archive.
- The 45-minute guard at $2.60/hour estimated $1.95 maximum against a $2
  budget. Provisioning started at 07:52:40 UTC on 2026-12-27. Terraform
  destroyed five managed resources and returned an empty state. By 08:03:28
  UTC separate inventory checks confirmed absence of the VM, boot disk,
  SSH rule, VPC, subnet and routes. These timestamps do not establish billed cost.
