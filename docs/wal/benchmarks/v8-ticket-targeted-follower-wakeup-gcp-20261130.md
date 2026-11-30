# V8 ticket-targeted durability follower wakeups on GCP

November 30, 2026. All runs used the same C4 host with two bundled NVMe Local SSDs, 100,000 successful Puts per run, 1 KiB values, no compaction, V8 Parallel WAL with Cursor Direct completion, direct FRONTIER and 1 MiB Point extent lookahead. Batch used 16 writers. The candidate was `c7ac5390`. The scoring baseline was `123ae868` and the diagnostic baseline was `6d56e419`.

The two Point16 smoke runs passed Cursor Direct, CPU sampling and follower outcome validation before scoring. The first matrix attempt stopped when the Point JSON parser rejected a valid Batch16 result without a latency object. The isolated runner was updated to parse Batch JSON and the entire matrix was rerun on the same VM. Only the complete rerun is scored below.

## Formal A/B

Five pairs per workload, with detailed diagnostics disabled. Changes are medians of within-pair relative changes. Wins mean less CPU or greater throughput.

| Workload | CPU/Put | CPU wins | Throughput | Throughput wins | P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Point1 | +0.16% | 2/5 | −1.08% | 1/5 | +2.88% |
| Point8 | +2.75% | 0/5 | −1.56% | 1/5 | −1.89% |
| Point16 | −12.26% | 5/5 | +0.96% | 4/5 | −13.25% |
| Batch16 | −2.44% | 5/5 | −0.39% | 1/5 | — |
| Batch64 | −1.82% | 3/5 | −0.22% | 2/5 | — |

Point16 arm medians were 60.85 → 53.32 μs/Put and 52,697 → 53,347 Put/s. CPU beat the 5% reduction target. Throughput missed the +3% target. Point8 CPU increased in all five pairs, and Point1 and Point8 throughput improved in only one pair each. Batch P99 was not collected.

## Acceptance decision

Retain ticket-targeted wakeups as the default. The accepted performance
exceptions are the Point8 CPU/Put regression (+2.75%) and the missed Point16
throughput target (+0.96% measured against +3%). These two checks remain failed
in the acceptance record.

## Paired diagnostic attribution

Three pairs per workload. Both arms used producer and durability sampling every 64 operations. CPU and rewait values are arm medians. Entry CPU is normalized per successful Put for each run using `(entry_cpu_ns / entry_cpu_samples) × (durability_acquire_calls / successful_puts)`, then summarized by arm median. Each capture recorded 1,562 entry samples over 100,000 successful Puts.

| Workload | Entry CPU, μs/Put | Follower CPU, μs/Put | Rewait / wait return | Driver CPU, μs/covered ticket |
| --- | ---: | ---: | ---: | ---: |
| Point1 | 0.42 → 0.43 | 0.00 → 0.00 | No wait returns | 20.86 → 20.77 |
| Point8 | 0.86 → 0.81 | 4.78 → 4.90 | 1.98% → 0.23% | 8.75 → 8.87 |
| Point16 | 1.45 → 1.47 | 13.98 → 9.01 | 39.00% → 3.87% | 9.93 → 9.46 |

Point16 Follower CPU fell 35.76% by paired median and rewaits met the ≤10% target. Driver CPU per covered ticket fell 5.52% by paired median. Point8 rewaits also fell, while Follower CPU per Put increased 1.69% by paired median.

## Verification and cleanup

The complete archive matched its SHA-256, all 70 planned runs had matching result and metadata files, and the remote exit manifest reported 70 launches with no failure. The initial partial archive was retained separately and also passed checksum validation. GCP inventory confirmed removal of the VM, boot disk, SSH firewall rule, route, subnet and VPC.

| Arm | Binary SHA-256 |
| --- | --- |
| Formal baseline | `59c45b357bd172f09382a4ec2e9822da3927dbecf39c2661fe1aadba795f2ef7` |
| Diagnostic baseline | `a7399c2588f1fcac79e1f670f2e470dbf0a8fba2276db544348b815882a70aca` |
| Candidate | `25cb6f9bab568086b7c354081cfbcb3a873a7656c8c03ae5e1e2d5c2f63bdb1f` |
