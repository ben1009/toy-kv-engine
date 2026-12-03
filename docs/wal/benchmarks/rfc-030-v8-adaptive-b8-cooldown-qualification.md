# RFC 030 B8 5 ms demotion cooldown qualification

The 5 ms candidate failed three guardrails. The recovery mixed workload
improved by 4.09%, the first 200 Point puts improved by 9.07%, and Point16
throughput fell by 3.58%. The 50 ms production default and 64-write Point
streak are retained.

## Method

One GCP `c4-standard-16-lssd` VM in `us-central1-c` ran all 70 tests on
ext4 over two NVMe Local SSDs in RAID0. Both cooldown settings used release
binaries from `f4e4f02e552880466bf20396d1c329cdd3f7e068`, the V8 candidate
profile, Adaptive, and 1 KiB values. The source patch was empty. The test
runner explicitly selected 50 ms or 5 ms and verified the active backend.
Adaptive diagnostics were disabled for all runs.

Each mixed run wrote 5,000 initial Point puts, then alternating phases of
Batch64 and Point1. There were 12 bursts, each with eight writers and four
calls per writer. The recovery workload cycled through Point phases of 32,
200 and 1,000 puts, matching the exploratory sweep. The frequent workload
cycled through 64 and 128 puts. Each of the two mixed workloads had 10
pairs. Each steady workload had five pairs. The runner reversed treatment
order between trials.

Mixed wall time begins at completion of the last initial Point1 put and
ends at completion of the last recovery put. It includes all intervening
phase gaps, worker joins, and setup for subsequent bursts. The first burst
is prepared before the initial Point1 phase begins. The first-200 rate sums
time across the eight full 200-put prefixes in the recovery workload.
The frequent workload contains shorter Point phases and is evaluated on its
full mixed throughput. Steady run sizes were 20,000 puts for Point1,
80,000 for Point16, and 524,288 for Batch64/w8.

## Results

Throughput and CPU changes are medians of within-pair comparisons.
Absolute throughput columns show each arm's median in puts/s.

| Workload or metric | 50 ms puts/s | 5 ms puts/s | Paired throughput change | Paired CPU/put change | Guardrail outcome |
|---|---:|---:|---:|---:|---|
| Recovery mixed | 42,787 | 45,272 | +4.09% | −7.81% | Throughput below +5%, CPU passed |
| Recovery first 200 | 5,039 | 5,612 | +9.07% | — | Below +15% |
| Frequent mixed | 78,632 | 81,667 | +5.53% | −1.94% | Passed |
| Point1 | 11,733 | 11,638 | +1.27% | +0.54% | Passed |
| Point16 | 53,680 | 51,873 | −3.58% | −0.12% | Throughput beyond −2%, CPU passed |
| Batch64/w8 | 610,044 | 608,384 | −0.18% | −1.44% | Passed |

Recovery mixed throughput increased in nine of ten pairs, with a range of
−15.04% to +26.60%. First-200 throughput increased in seven of ten pairs,
with a range of −25.47% to +66.70%. Point16 declined in three of five pairs,
with a range of −5.95% to +1.71%. The formal runs therefore show a recovery
benefit and lower mixed CPU/put, with insufficient benefit and an additional
steady-state regression under the specified gates.

## Verification

The retained `b8-qualification.tar.gz` has SHA-256
`b464ccb3307dae35518f7b25284cafcffd5e6ad7e7da3fbb7931ca87b08cc043`.
The checksum, plan, completion summaries, and all 70 result/metadata pairs
were verified locally before teardown.

Cloud inventory confirmed removal of the VM, boot disk, temporary SSH rule,
egress route, subnet, and VPC.
