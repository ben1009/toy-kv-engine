# Post-#589 integrated #590 performance confirmation

Date: 2026-12-01

## Scope

This run checks the #590 branch after integrating #589. It compares the new main baseline with the current pushed #590 head:

- Baseline: 2c8db0d23c2fbbc56fdea7148d4c58e47f6b99e7
- Candidate: 9b1ae03ff1e3d4f20295ed17ad88025cb6dceb79

Both binaries were built from those exact commits on the same c4-standard-16-lssd VM (16 vCPUs, two NVMe Local SSDs) with the bench feature. The run did not enable sampled CPU attribution, perf, or detailed WAL diagnostics.

The 50-run matrix contains five paired repetitions each for Point1, Point8, Point16, Batch16, and Batch64. Each run performed 100,000 writes with 1 KiB values, V8 Parallel WAL, Direct FRONTIER, Cursor Direct completion, 1 MiB sliding Point extent lookahead, and compaction disabled. Arm order was counterbalanced within pairs.

## Results

CPU/Put is calculated as (process user CPU ms + process system CPU ms) × 1,000 / completed writes. Each percentage is the median of the five within-pair candidate-versus-baseline percentage changes. CPU improvements mean lower CPU/Put; throughput and P99 improvements mean higher throughput and lower P99 respectively.

| Workload | CPU/Put change (wins) | Throughput change (wins) | P99 change (wins) |
| --- | ---: | ---: | ---: |
| Point1 | +0.34% (1/5) | −1.38% (2/5) | +4.46% (2/5) |
| Point8 | +3.68% (0/5) | +0.49% (3/5) | +5.87% (2/5) |
| Point16 | −10.64% (5/5) | +1.63% (5/5) | +5.55% (2/5) |
| Batch16 | −2.08% (3/5) | −0.83% (0/5) | Not sampled |
| Batch64 | −1.84% (4/5) | +0.06% (4/5) | Not sampled |

The Point16 CPU result is 60.14 → 53.84 μs/Put by arm medians, and all five paired comparisons improved. Throughput improved in all five pairs, but the paired median gain of 1.63% remains below the previous +3% target.

Point8 CPU/Put regressed in all five pairs, with a +3.68% paired median change. The Point1 throughput change was −1.38%. Batch16 throughput fell in all five pairs, while Batch64 was effectively unchanged.

Point P99 paired medians were 4.46% to 5.87% higher on the candidate, but candidate P99 was lower in only two of five pairs for each Point workload. Treat this as a tail-latency regression signal with limited sample strength, not as a stable improvement.

## I/O and artifact validation

All 50 results reported stable WAL I/O metadata. Every run reported V8 format, parallel I/O, and Cursor Direct completion enabled at both the start and end of measurement.

The transferred archive checksum passed. summary.json reports complete=true and 50 planned / 50 completed runs. remote-exit.json reports failed=false and 50 runs started. Every planned ID has a successful 100,000-write result and matching run-metadata.json with the expected commit and binary SHA-256.

- Baseline binary SHA-256: 989ba0c90fb0ea9d4955d20800154c4cfdfc901d867fde4790855767ef14b395
- Candidate binary SHA-256: 451aa205189e18484041b9680be8cd285a584461a17132ead61227421ad47541
- Archive SHA-256: 0fb804fcbbb88bcb4868696851f06a8414346379cd474a4ee0c0384d92c2cf64
- Matrix runner SHA-256: 2f604fd9a79723433a48bdef86d04b2b417ac46ff0fd7b2b524bb3693a223499
- Bootstrap runner SHA-256: 2457fa248d442da412eb2e859f00f60f84e59841b2d4ca07b2988dd3d065c70a

The raw archive is retained locally at /tmp/post589-590-gcp/results/post589-590.tar.gz with its checksum file and extracted run records.

## GCP cleanup

The read-only capacity and benchmark-runner preflights passed. The isolated VPC ingress audit confirmed SSH was restricted to the current IPv4 /32. The VM used the authorized 60-minute server-side lifetime and $2 estimated-spend ceiling.

Terraform destroy completed. Project-explicit inventory checks found zero remaining benchmark instances, boot disks, SSH firewall rules, isolated networks, subnets, or routes; Terraform state is empty.

## Status

This integrated comparison confirms a repeatable Point16 CPU reduction, but also shows a repeatable Point8 CPU regression and does not reach the prior Point16 throughput target. The Point P99 paired medians also do not show an improvement. PR #590 remains open; no merge was performed.
