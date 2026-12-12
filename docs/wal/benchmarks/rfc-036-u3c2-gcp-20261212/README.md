# RFC 036 U3c-2 concurrent Fsync on GCP, 2026-12-12

**Keep W=1 and one Fsync.** At W=2, allowing two Fsyncs recovered some throughput and reduced high-concurrency P99. On Point32, D beat C in all five pairs and lost to B in all five. No workload showed a positive median throughput change from B to D.

## Design and qualification

This [RFC 036](../../../../rfcs/036-multi-inflight-v8-durability-protocol.md) mechanism study follows [U3c-1b](../rfc-036-u3c-1b-overlapping-frontier-gcp-20261212.md). A used the merged #694 base at W1/F1. B, C and D used the same #695 binary at W1/F1, W2/F1 and W2/F2 respectively. Both builds used unpatched release sources with the bench feature, worker-local durability, short coalescing, io_uring and CPU 0 worker affinity.

One us-central1-c c4-standard-16-lssd host ran Linux 7.0.0-1021-gcp with two 375 GiB NVMe Local SSDs on md0 RAID0, 512 KiB chunks and ext4 with discard.

Both traced D qualification runs passed with 20,000 writes each. Actual submitted depth peaked at two. Point32 overlapped for 16,915,942 ns across 17.34% of cycles and AsyncC64 for 16,370,027 ns across 17.57%. Invalid events, dropped samples and blocking fallbacks were zero.

## Unprofiled performance

Five rounds rotated arm order within each workload. Each run used 1 KiB values, 100,000 puts or 500,000 for Batch16 with 16 writers, and latency sampling every ten operations. AsyncC64 used four Tokio threads. Throughput columns are median ops/s. Changes are medians of within-round percentage changes. Lower P99 and CPU/put are better.

| Workload | A | B | C | D | D/C throughput | D/B throughput | D/B P99 | D/B CPU/put | D/B ops/sync |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|Point1|8163|8186|8183|8149|−0.18%|−0.30%|+5.81%|−0.16%|0%|
|Point8|39194|39723|38589|38653|+0.70%|−1.88%|−11.77%|+4.80%|+4.79%|
|Point16|62465|62754|62338|62277|+0.45%|−1.25%|−10.13%|+7.39%|−17.62%|
|Point32|72978|73578|71757|72726|+1.36%|−1.11%|−5.88%|+2.80%|−12.94%|
|AsyncC64|76532|76510|75433|75883|+0.72%|−0.99%|−1.65%|−0.25%|−12.71%|
|Batch16|456800|459022|446080|450380|+0.96%|−2.13%|+4.99%|+2.36%|−15.34%|

B/A median throughput changes ranged from −0.12% to +1.47%. On Point16, B to D reduced median operations per sync from 6.53 to 5.38. Smaller groups may explain part of the CPU increase. RFC 036 closes here. RFC 037 will compare durability primitives with fixed group sizes. Five pairs give limited evidence for small differences.

### W1 equivalence exception and extreme tails

**W1 equivalence is incomplete.** Batch16 B/A P99 increased 5.70% at the paired median, exceeding the earlier 5% limit in three of five rounds. In execution order the changes were −1.14%, +5.70%, +7.13%, +7.39% and −0.64%. No waiver is assumed. The submission gate above establishes concurrency only.

The original archive supplied all 149 sampled P99.9 values. Convert each run's `metrics.latency.p999_ms` to `p999_us` by multiplying by 1,000. As for P99, compute 100 × (candidate / baseline − 1) for each matched round and take the median of the five percentages. Only unprofiled runs enter these comparisons.

| Workload | B/A P99.9 | D/B P99.9 | D/B lower P99.9 |
|---|---:|---:|---:|
| Point1 | −5.75% | +1.29% | 2/5 |
| Point8 | −10.35% | −15.55% | 3/5 |
| Point16 | +13.10% | −23.71% | 5/5 |
| Point32 | +1.19% | −6.58% | 5/5 |
| AsyncC64 | +2.24% | −7.07% | 4/5 |
| Batch16 | +0.26% | +0.45% | 2/5 |

D lowered P99 in all five pairs on Point8, Point16, Point32 and AsyncC64. Only Point16 and Point32 repeated that pattern at P99.9. Point16 also shows a B/A P99.9 increase despite flat median P99. Interpret extreme tails cautiously. Batch16 has 3,136 latency samples per run, leaving roughly three observations above P99.9.

## Diagnostics

Three rounds per workload and arm, each with 20,000 puts, used cycle tracing and tracefs. All 27 traces had zero overruns, dropped samples, invalid ordering and blocking fallbacks. Each column reports medians. The ext4 overlap column measures time with concurrent sync calls as a percentage of time with any such call on the most frequently data-synced md0 inode. B and C recorded zero overlap there.

| Workload | D cycles overlapping | D ext4 overlap | Full-run QD B/C/D | Write QD B/C/D | Write idle B/C/D |
|---|---:|---:|---|---|---|
|Point16|20.27%|45.89%|1.041/1.114/1.049|1.364/1.396/1.375|26.10/26.96/27.08%|
|Point32|15.82%|34.71%|1.284/1.319/1.505|1.710/1.759/1.927|26.47/26.60/27.52%|
|AsyncC64|24.37%|50.22%|1.541/1.651/1.678|2.191/2.299/2.151|26.71/25.65/23.73%|

Write QD integrates outstanding guest NVMe writes between the first and last datasync entries on that inode. It excludes discard but may include journal and metadata writes. The inode call count matched queued io_uring FSYNC requests in every trace. Overlapping calls can share waits. No guest NVMe issue carried the F flag. These traces establish neither physical flush parallelism nor a specific JBD2 bottleneck. Point32 write QD exceeded C in two of three D runs. This study did not run the wider promotion matrix with Segment, Mixed and additional async concurrency levels.

## Data and provenance

[Runs](runs.csv) includes throughput in ops/s, P99 in microseconds, CPU in microseconds per put, and whole-trace diagnostics including system-wide ext4 overlap. [Kernel measurements](kernel.csv) restrict ext4 overlap to the inferred WAL inode and report write QD and idle percentage. [Paired comparisons](comparisons.csv) include throughput win counts. The raw archive and temporary runner remain local. All 149 planned results matched their metadata and binary hashes.

| Artifact | Commit | SHA-256 |
|---|---|---|
| write-perf-base | 10e495285d78e3b2cc860855caf16981f05d20fb | 8e2b63554daeb668f02f759a729250c3e624d8ea72c2887fa8c3355333b26c85 |
| write-perf-head | aa13f5944f4ab7e27afed89de0c00c28727fd9fb | ddbf72bde2fced6d47b00fc502b67cc52fdd865bc4c5c08492e1630d17b6390e |
| run.py | — | 209bbed7b96bdfdf766d87b299c3d1fb8946987a662bb5993a13d42d4fde9f45 |
| results.tar.gz | — | 6b1b91199d0ca52a12b5dd820642df5685e65fdc81f694bbb61fa8e5a758a134 |
