# RFC 030 B9 final V7 / V8 qualification

Tested commit `3b0016c896ee62eedf65d56078d2e31332a5008b` on one GCP C4 Local SSD host. All 150 runs completed, with five matched triplets per workload. Adaptive used a 50 ms cooldown and a 64-Point demotion streak. Diagnostics were disabled. The harness verified the effective format and backend for every run.

Release binaries came from one commit. Each run used a fresh database and 1 KiB values. Backend order rotated across triplets. Absolute values are medians across five runs. Percentage changes are medians of within-triplet ratios.

## Decision

Keep V8 Worker as the default data backend and retain Adaptive as an explicit option. Adaptive raised Point1 throughput by 93.23% versus V7 and 41.76% versus Worker, at a median 21.99 µs of CPU per Put. It also improved end-to-end throughput over both controls in the two mixed workloads. Against V7, Point2, Point4 and Point8 P99 rose 27.16%, 30.18% and 50.85%, respectively. V8 Worker exhibits the same pattern against V7 on those workloads.

Relative to Worker, Adaptive's mixed Batch P99 increased 11.40% in Recovery and 41.45% in Frequent. Adaptive processed the first 200 eligible recovery puts at 6,115 puts/s, 11.78% above Worker. That rate was 48.81% of Adaptive's own initial Point1 rate. The aggregate post-burst Point rate reached 69.52% of its own initial rate in Recovery and 45.61% in Frequent. These aggregates include the early writes across repeated bursts and measure a different interval from B4's steady 10,000-Put recovery.

The matrix covers one host and five triplets per workload. It measures API latency and throughput under these workloads. It does not establish whether the fixed cooldown or another transition cost accounts for the mixed Batch tails.

## Host and artifacts

All runs used a `c4-standard-16-lssd` VM in `us-central1-c`, with ext4 on RAID0 across two 375 GiB NVMe Local SSDs. The mount used `noatime,stripe=256`. Both V8 arms used the candidate I/O profile. Point1, Point2, Point4, Point8 and Point16 used 20,000, 40,000, 60,000, 80,000 and 80,000 puts per run, respectively. Batch16 used 262,144 puts and each Batch64 workload used 524,288. Steady API calls were sampled individually. The source patch was empty. The retained archive includes the runner, binary hashes, exact schedule, host metadata, and per-run output and metadata. The first attempt exposed that V7 omits the optional V8 backend field. Scoring restarted on the same host with the same binaries after correcting the validator.

## Throughput and process CPU

| Workload | V7 puts/s | Worker puts/s | Adaptive puts/s | V7 µs/put | Worker µs/put | Adaptive µs/put | Worker vs V7 (rate / CPU) | Adaptive vs V7 (rate / CPU) | Adaptive vs Worker (rate / CPU) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| point1 | 6,496 | 8,841 | 12,617 | 73.35 | 52.06 | 21.99 | +36.31% / -28.71% | +93.23% / -69.64% | +41.76% / -57.70% |
| point2 | 12,568 | 13,116 | 12,973 | 45.94 | 44.88 | 45.32 | +5.02% / -2.62% | +3.13% / -1.45% | -1.80% / +1.06% |
| point4 | 22,630 | 22,731 | 22,504 | 39.58 | 38.84 | 39.51 | +0.45% / -1.79% | +0.61% / -0.42% | +0.17% / +1.99% |
| point8 | 36,156 | 37,077 | 37,289 | 38.55 | 42.62 | 43.44 | +2.55% / +10.28% | +3.13% / +12.70% | +0.57% / +2.19% |
| point16 | 49,689 | 54,441 | 53,986 | 52.33 | 52.74 | 52.82 | +9.62% / +0.73% | +8.43% / +1.08% | -1.08% / +0.26% |
| batch16-w16 | 261,597 | 410,614 | 411,659 | 8.12 | 7.72 | 7.77 | +57.91% / -4.90% | +57.39% / -4.41% | -0.29% / +0.44% |
| batch64-w8 | 518,921 | 607,936 | 608,991 | 4.66 | 4.20 | 4.17 | +17.36% / -10.73% | +16.80% / -11.76% | -0.01% / -1.27% |
| batch64-w16 | 617,254 | 617,597 | 616,215 | 5.19 | 4.70 | 4.73 | -0.01% / -9.21% | -0.33% / -8.71% | -0.20% / -0.49% |
| recovery | 34,877 | 32,777 | 47,699 | 16.35 | 13.34 | 9.63 | -8.48% / -17.83% | +39.89% / -41.13% | +52.42% / -28.22% |
| frequent | 84,519 | 99,261 | 105,499 | 8.51 | 7.17 | 6.86 | +16.81% / -15.87% | +24.18% / -18.60% | +8.28% / -3.81% |

## API call latency

Each cell gives P50 / P99 / P999 in µs. Batch values measure the full Batch API call. Mixed Batch phases provide 384 calls per run, so the nearest-rank P999 equals the per-run maximum.

| Workload | V7 Parallel | V8 Worker | V8 Adaptive |
| --- | --- | --- | --- |
| point1 | 144.1 / 406.5 / 1,312.4 | 104.6 / 352.9 / 516.7 | 73.9 / 245.1 / 465.3 |
| point2 | 151.0 / 376.5 / 639.9 | 123.0 / 453.4 / 743.5 | 123.5 / 477.9 / 861.6 |
| point4 | 162.9 / 391.0 / 697.8 | 144.1 / 504.3 / 792.8 | 147.8 / 504.2 / 803.0 |
| point8 | 203.8 / 453.6 / 781.0 | 190.1 / 706.0 / 922.2 | 189.4 / 686.8 / 902.8 |
| point16 | 291.2 / 760.2 / 1,024.2 | 248.3 / 787.7 / 1,192.5 | 250.1 / 779.4 / 1,206.7 |
| batch16-w16 | 703.5 / 2,359.6 / 2,686.9 | 607.7 / 1,061.0 / 1,481.3 | 609.9 / 1,084.6 / 1,555.9 |
| batch64-w8 | 1,001.6 / 1,340.2 / 1,671.5 | 774.1 / 1,397.1 / 1,650.8 | 779.5 / 1,406.0 / 1,614.0 |
| batch64-w16 | 1,461.8 / 2,917.8 / 3,385.2 | 1,596.6 / 2,647.1 / 3,007.0 | 1,589.7 / 2,763.8 / 3,302.0 |
| recovery Point | 140.7 / 363.3 / 1,272.6 | 199.9 / 347.6 / 694.0 | 76.9 / 260.4 / 436.2 |
| recovery Batch | 1,032.8 / 2,770.7 / 3,556.8 | 762.7 / 2,299.5 / 2,447.8 | 771.1 / 2,536.1 / 2,771.8 |
| frequent Point | 240.9 / 440.0 / 877.8 | 194.0 / 265.3 / 572.9 | 182.0 / 266.7 / 447.2 |
| frequent Batch | 1,026.9 / 1,963.8 / 2,400.5 | 722.1 / 1,583.7 / 1,741.6 | 708.3 / 2,240.1 / 2,357.0 |

## Mixed workload recovery

Each mixed run starts with 5,000 Point puts followed by 12 Batch64 bursts interleaved with Point phases. Each burst uses eight writers and four calls per writer. Recovery cycles through 32, 200 and 1,000 Point puts. Frequent cycles through 64 and 128. Mixed wall time includes thread and request preparation after the initial Point phase. Recovery rates compare aggregate post-burst Point throughput with each run’s initial Point throughput. First-200 rates use only Point phases with at least 200 puts.

| Workload | Backend | Post-burst Point puts/s | Own initial rate | First 200 puts/s | Own initial rate (first 200) |
| --- | --- | --- | --- | --- | --- |
| recovery | V7 Parallel | 6,381 | 95.02% | 5,793 | 86.27% |
| recovery | V8 Worker | 5,839 | 64.74% | 5,471 | 61.61% |
| recovery | V8 Adaptive | 8,709 | 69.52% | 6,115 | 48.81% |
| frequent | V7 Parallel | 4,686 | 71.28% | — | — |
| frequent | V8 Worker | 5,359 | 60.21% | — | — |
| frequent | V8 Adaptive | 5,824 | 45.61% | — | — |

## Verification

Archive SHA-256 `b30feab6bbbf1791b01b65e988080f795a1e582a1164198bf8e975937061d09c`. The archive checksum, plan, run metadata and result files passed local verification.
Cloud inventory confirmed deletion of the VM, boot disk, SSH rule, egress route, subnet and VPC.
