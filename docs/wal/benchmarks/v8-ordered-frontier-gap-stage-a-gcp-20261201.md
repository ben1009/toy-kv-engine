# V8 ordered DATA submission across FRONTIER gaps

Same-host GCP A/B of fbe1d363 and 3f8d75fa on c4-standard-16-lssd, with ext4 over two Local SSDs in RAID0. Both arms used 100,000 successful 1 KiB puts per run, full latency sampling, fresh databases, no compaction, direct FRONTIER, Cursor Direct and 1 MiB Point extent lookahead. Each workload used five counterbalanced score pairs and three independent diagnostic pairs sampled every 64 calls.

CPU figures are in microseconds per Put, throughput is in Put/s, and P99 is in milliseconds. DATA submission CPU estimates sum the extent request, submission mutex wait and hold, and condition variable wait phases. Group build is included in lock hold. CPU estimates scale the mean sampled phase costs by submission calls per successful Put. Hit rate divides ordered single-frame submits by DATA submission calls.


### Score

| Writers | Metric | Baseline median | Candidate median | Paired median change | Individual changes |
|---|---|---:|---:|---:|---|
| 1 | CPU/Put | 53.078 | 51.369 | -3.54% | -16.07%, -4.33%, -3.22%, -1.74%, -3.54% |
| 1 | Throughput | 8596.153 | 8702.341 | +1.13% | +8.51%, +5.54%, +1.05%, +1.13%, -0.06% |
| 1 | P99 | 0.395 | 0.420 | +3.61% | +9.67%, -31.07%, +3.61%, +3.60%, +25.86% |
| 8 | CPU/Put | 43.036 | 42.661 | -0.26% | +1.90%, -2.26%, -0.26%, -1.41%, +0.94% |
| 8 | Throughput | 36445.536 | 36489.345 | +0.20% | +1.02%, +0.12%, +0.20%, +0.61%, -0.45% |
| 8 | P99 | 0.686 | 0.696 | +1.90% | +2.79%, +1.90%, -6.87%, +3.06%, +1.60% |
| 16 | CPU/Put | 52.911 | 52.801 | +0.04% | +0.40%, +0.03%, +0.04%, -1.03%, +0.05% |
| 16 | Throughput | 53532.472 | 53758.438 | +0.42% | +0.05%, +0.42%, -1.23%, +0.73%, +3.45% |
| 16 | P99 | 0.785 | 0.780 | -0.40% | -0.40%, -1.57%, +4.70%, +0.48%, -0.72% |

### Diagnostic

| Writers | Metric | Baseline median | Candidate median | Paired median change | Individual changes |
|---|---|---:|---:|---:|---|
| 1 | Ordered hit rate | 0.001 | 100.000 | +100.00 pp | +100.00 pp, +100.00 pp, +100.00 pp |
| 1 | DATA submission CPU/Put | 7.850 | 6.627 | -15.58% | -13.87%, -15.58%, -16.94% |
| 1 | Group build CPU/Put | 0.992 | 0.371 | -62.42% | -62.42%, -62.21%, -63.31% |
| 8 | Ordered hit rate | 73.115 | 86.552 | +13.84 pp | +13.41 pp, +14.06 pp, +13.84 pp |
| 8 | DATA submission CPU/Put | 7.572 | 7.535 | -1.29% | -1.93%, -1.29%, -0.20% |
| 8 | Group build CPU/Put | 0.619 | 0.541 | -14.63% | -14.63%, -11.39%, -16.15% |
| 16 | Ordered hit rate | 69.806 | 80.280 | +10.56 pp | +10.56 pp, +10.60 pp, +9.98 pp |
| 16 | DATA submission CPU/Put | 8.302 | 8.072 | -2.41% | -0.18%, -2.41%, -4.47% |
| 16 | Group build CPU/Put | 0.699 | 0.637 | -8.78% | -1.63%, -8.78%, -20.34% |

Point1 met the ordered hit rate (99% minimum), DATA submission CPU (15% reduction) and process CPU (3% reduction) targets. CPU/Put improved in all five score pairs. Throughput improved 1.13%, below its 3% target. Point1 P99 rose 3.61% at the paired median and 25.86% in pair 5. Point8 and Point16 showed small median changes.

All 48 captures passed archive, source, binary, and run metadata verification. Archive SHA-256 `574f53cd3835b4f6dae4577df69703dda3c87c1d4774441fb1c43135e720734c`.

Inventory checks confirmed removal of the VM, boot disk, VPC, subnet, route, and firewall rule.

## Batch guardrails

A separate same-host C4 capture compared the same commits and WAL settings. Batch16 and Batch64 each ran five counterbalanced pairs with 16 writers and 100,000 successful puts per run. P99 is measured per batch call with full latency sampling. The paired median limits were CPU/Put +2%, throughput −2%, and P99 +5%.

| Workload | Pair | CPU/Put | Throughput | P99 |
|---|---|---:|---:|---:|
| Batch16/w16 | 1 | +0.78% | +5.67% | -12.37% |
| Batch16/w16 | 2 | +0.69% | +0.88% | +3.97% |
| Batch16/w16 | 3 | +0.75% | -1.21% | +4.89% |
| Batch16/w16 | 4 | -0.80% | -1.84% | +13.35% |
| Batch16/w16 | 5 | +0.64% | +1.61% | -14.62% |
| Batch16/w16 | Median (pass) | +0.69% | +0.88% | +3.97% |
| Batch64/w16 | 1 | +1.92% | +0.21% | +9.11% |
| Batch64/w16 | 2 | -1.51% | +0.00% | +2.64% |
| Batch64/w16 | 3 | +1.47% | +0.35% | +3.85% |
| Batch64/w16 | 4 | -0.66% | +0.34% | +7.79% |
| Batch64/w16 | 5 | -4.15% | +0.35% | +8.96% |
| Batch64/w16 | Median (fail) | -0.66% | +0.34% | +7.79% |

Batch16 passed all three median gates. Batch64 missed the P99 gate at +7.79%, with higher P99 in all five pairs. The capture does not isolate the cause of the latency difference.

All 20 runs passed archive and run metadata validation. Archive SHA-256 `a9be0cb3a305106fce8c4d79e886e962cfa8020e97e21520af14b8776e2accb6`.

Inventory checks confirmed removal of the VM, boot disk, VPC, subnet, route, and firewall rule.

## Batch64 three-way isolation

Same-host Batch64/w16, 100,000 successful puts per run, full batch latency sampling, with the same WAL configuration as the guardrail capture. A was fbe1d363. B was 3f8d75fa. C applied only the original inline gap check in submit_group_locked to B. The C patch SHA-256 was a86a62c4769c96b0fb32975db229c8928b49721ffb1aa6c4ec40e197c2a0fb14. The five scored orders were ABC, BCA, CAB, ACB and CBA.

The three diagnostic runs used builds with the same benchmark-only change enabling the existing DATA CPU probe for Batch. The first diagnostic attempt was rejected by the Point-only CLI guard. The second was rejected because the HOL probe cannot run with the progress ring. The scored runs were retained. The final diagnostics used the existing durability progress wait probe, which also covers other sources of progress and cannot isolate DATA completion wait. Group sizes and cycle coverage count WAL tickets, not logical puts.

| Comparison | Metric | Pair 1 | Pair 2 | Pair 3 | Pair 4 | Pair 5 | Median |
|---|---|---:|---:|---:|---:|---:|---:|
| B/A | CPU/Put | -1.27% | -1.83% | -4.45% | -0.62% | -4.72% | -1.83% |
| B/A | Throughput | +0.07% | -0.32% | -0.00% | -0.72% | -0.16% | -0.16% |
| B/A | P99 | +8.85% | +10.09% | -3.57% | +4.18% | +10.77% | +8.85% |
| C/A | CPU/Put | -1.09% | -3.06% | -3.48% | -0.80% | -2.83% | -2.83% |
| C/A | Throughput | +0.46% | +0.74% | +0.22% | -0.52% | -0.03% | +0.22% |
| C/A | P99 | +14.19% | +1.00% | -2.24% | +2.45% | +5.15% | +2.45% |
| C/B | CPU/Put | +0.19% | -1.25% | +1.02% | -0.18% | +1.99% | +0.19% |
| C/B | Throughput | +0.40% | +1.06% | +0.23% | +0.20% | +0.13% | +0.23% |
| C/B | P99 | +4.91% | -8.26% | +1.38% | -1.66% | -5.08% | -1.66% |

| Arm | Ordered hits | Group histogram (1/2/3–4/5–8/9–16/17+) | Submission lock hold CPU μs/sample | Progress wait samples | Mean progress wait μs | Mean tickets/sync | Sync samples | fdatasync P99 μs |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| A | 0 | [100, 332, 203, 25, 0, 0] | 4.471 | 2 | 420.934 | 8.909 | 176 | 982.167 |
| B | 0 | [116, 341, 180, 32, 0, 0] | 17.014 | 2 | 0.000 | 9.561 | 164 | 865.517 |
| C | 0 | [107, 344, 197, 23, 0, 0] | 6.476 | 2 | 163.103 | 8.385 | 187 | 1022.324 |

B reproduced the Batch64 P99 regression. C passed the +5% gate relative to A, but improved over B in only three of five blocks with a −1.66% paired median. This capture does not establish the helper as the cause. All three arms reported zero ordered fast-path hits. B had the largest measured submission lock hold CPU and the lowest fdatasync P99 in the single diagnostic block. Progress wait had only two observations per arm. No production change was made based on these results.

All 18 planned records passed verification. Archive SHA-256 `c01ae020ad44c815877a97a86c96e1c50b065ee8067c528969445e2ae34fa430`.

Inventory checks confirmed removal of the VM, boot disk, VPC, subnet, route, and firewall rule.

## Final C qualification

Compared fbe1d363 with 2d92d781 in five counterbalanced pairs per workload on one c4-standard-16-lssd VM. Each run used a fresh database, 100,000 successful 1 KiB puts, full latency sampling, Cursor Direct, direct FRONTIER and the previous extent lookahead settings. Batch P99 is per batch call. The median guardrails were CPU/Put +2%, throughput −2% and P99 +5%. Point1 additionally required CPU/Put to decrease by at least 3%.

| Workload | Pair | CPU/Put | Throughput | P99 |
|---|---|---:|---:|---:|
| Point1 | 1 | -3.75% | +4.03% | -15.16% |
| Point1 | 2 | +0.15% | -1.34% | +4.29% |
| Point1 | 3 | -0.68% | +1.29% | -16.65% |
| Point1 | 4 | -1.81% | +1.49% | -11.03% |
| Point1 | 5 | -0.51% | +0.75% | +7.63% |
| Point1 | Median (fail) | -0.68% | +1.29% | -11.03% |
| Point8 | 1 | +1.55% | -5.46% | +21.27% |
| Point8 | 2 | +0.43% | +0.54% | -1.46% |
| Point8 | 3 | +0.58% | +2.84% | -3.04% |
| Point8 | 4 | -0.19% | +0.78% | -2.71% |
| Point8 | 5 | +0.78% | +0.83% | -1.93% |
| Point8 | Median (pass) | +0.58% | +0.78% | -1.93% |
| Point16 | 1 | -1.95% | +1.42% | -1.91% |
| Point16 | 2 | -0.69% | +1.19% | +0.45% |
| Point16 | 3 | +1.59% | -0.30% | +0.48% |
| Point16 | 4 | -0.09% | -1.19% | +0.93% |
| Point16 | 5 | -2.52% | +0.51% | -1.41% |
| Point16 | Median (pass) | -0.69% | +0.51% | +0.45% |
| Batch16/w16 | 1 | +1.45% | +0.92% | -9.03% |
| Batch16/w16 | 2 | +0.60% | +1.00% | -9.12% |
| Batch16/w16 | 3 | -2.91% | -0.11% | -0.19% |
| Batch16/w16 | 4 | -0.02% | +2.70% | -4.34% |
| Batch16/w16 | 5 | -0.75% | -1.95% | +31.97% |
| Batch16/w16 | Median (pass) | -0.02% | +0.92% | -4.34% |
| Batch64/w16 | 1 | -1.04% | -0.21% | +22.41% |
| Batch64/w16 | 2 | -1.20% | -0.53% | -6.26% |
| Batch64/w16 | 3 | -1.49% | -0.48% | -7.72% |
| Batch64/w16 | 4 | +3.89% | +0.02% | +10.44% |
| Batch64/w16 | 5 | -1.01% | +0.76% | -3.41% |
| Batch64/w16 | Median (pass) | -1.04% | -0.21% | -3.41% |

Batch64 passed at −3.41% median P99, with increases of +22.41% and +10.44% in two pairs. Point1 CPU/Put fell 0.68% at the paired median and improved in four of five pairs. The earlier Stage A result of −3.54% did not reproduce with C in this capture. Point1 missed its CPU gate, so this qualification does not meet the conditions for merging.

All 50 runs passed archive and run metadata validation. Archive SHA-256 `23c12b4c18700ac6f128daec370db808c85b4fd0d6fb65f9a87b8461c1eae127`.

Inventory checks confirmed removal of the VM, boot disk, VPC, subnet, route, and firewall rule.
