# Concurrent direct DATA I/O screening

## Decision

Pause the unbounded Concurrent Direct DATA WAL prototype and continue screening bounded concurrent `pwrite` in the standalone benchmark. At 1 and 4 writers, direct writes lowered CPU and P99 while raising IOPS. Direct writes passed the CPU screen at all four writer counts. At 8 and 16 writers, P99 increased in all five pairs. At 16 writers, IOPS increased by 0.51% and P99 increased by 23.01%.

Direct-write throughput rose from about 169,000 to 172,000 IOPS between 8 and 16 writers while mean RAID queue depth rose from 6.71 to 14.87. This is consistent with storage saturation on the tested host. The closed-loop comparison also achieved different rates at 8 writers, so it leaves open how the execution models compare at equal throughput.

## Setup

Source commit `2c97133962c21b7ea3d8e28dd111fc0434d67007`. A single GCP c4-standard-16-lssd with 16 vCPUs and two 375 GiB Local SSDs ran ext4 on RAID0. Each scored run overwrote 100,000 aligned 4 KiB blocks through O_DIRECT in the same preallocated, initialized file. Each writer awaited completion before issuing another request. Five adjacent A/B pairs at each concurrency alternated the order. The worker arm reused the repository IoWorker and the harness serialized ticket submissions and relayed completions to writers. Measurements cover DATA write completion. They exclude WAL encoding, admission, FRONTIER and durability sync.

## Scored results

| Writers | CPU µs/write (Worker → pwrite) | CPU change | IOPS (Worker → pwrite) | IOPS change | P99 µs (Worker → pwrite) | P99 change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 45.69 → 4.87 | -89.33% | 14,143 → 31,115 | +119.75% | 83.96 → 41.26 | -50.89% |
| 4 | 24.67 → 5.02 | -79.75% | 51,939 → 120,464 | +130.51% | 99.62 → 41.62 | -58.27% |
| 8 | 21.10 → 4.92 | -76.60% | 94,518 → 169,135 | +77.46% | 104.37 → 364.74 | +248.50% |
| 16 | 18.40 → 5.45 | -70.01% | 171,114 → 171,784 | +0.51% | 370.81 → 456.08 | +23.01% |

Values are arm medians and paired median changes. The P99 change ranged from +84.32% to +259.70% at 8 writers and +12.73% to +38.86% at 16 writers.

| Writers | Context switches/write | Mean RAID queue depth | Syscalls/write |
| ---: | ---: | ---: | ---: |
| 1 | 4.00 → 1.00 | 0.34 → 0.75 | 22.02 → 1.02 |
| 4 | 1.90 → 1.00 | 1.45 → 3.14 | 11.26 → 1.02 |
| 8 | 1.56 → 1.00 | 3.08 → 6.71 | 9.64 → 1.03 |
| 16 | 1.31 → 1.00 | 6.78 → 14.87 | 8.38 → 1.04 |

Each pair of values lists Worker then pwrite. Queue depth is a time-weighted estimate from the RAID block device counters. Syscalls come from separate 16,384-write perf stat runs and include process setup and shutdown. The main archive contains the initial unavailable bpftrace diagnostics. The successful perf logs and checksum are stored beside the archive.

## Bounded concurrency follow-up

Status update: Screening is paused while [RFC 032](../../../rfcs/032-v8-native-async-wal-pipeline.md) proceeds. The plan below records the proposed follow-up.

Limit outstanding physical writes with a permit held only during `pwrite`. Keep the logical writer count and the one-outstanding-request-per-writer rule from the first screening. Acquire the permit after starting the writer latency timer and report permit wait separately from time inside `pwrite`.

| Writers | Maximum concurrent `pwrite` calls | Repetitions per cap |
| ---: | --- | ---: |
| 8 | 2, 4, 6, 8 | 5 |
| 16 | 2, 4, 6, 8, 16 | 5 |

Run 45 candidate scores plus interleaved Worker controls on the same host. Compare CPU/write, IOPS, writer P99, and observed RAID queue depth. Run a separate matched-throughput A/B with the same pacing for both arms. Record offered and achieved rates and report latency comparisons at comparable achieved rates.

Audit the benchmark's ordered submission and completion relay overhead before using the CPU delta to size a WAL benefit. The harness uses its own submission lock and completion relay. Production V8 uses Cursor Direct completion. Publish the follow-up harness and per-run measurements so those differences can be reviewed.

## Reproducibility

The run archive contains the exact source patch, benchmark plan, per-run metadata and results, and observed I/O environment. All 40 planned scores and the archive checksum were verified before cleanup. Compute inventory confirmed removal of the VM, boot disk, SSH firewall rule, egress route, subnet, and VPC. The raw archive and successful syscall logs are retained with the local experiment results.

| Artifact | SHA-256 |
| --- | --- |
| Source patch | `70b631a1a1b4e4402c24e9c2b13b3f6f74beb25c90641b202c359d53b0430a24` |
| Formal run archive | `40d30e76b7846dbfe485e93d10f6fc74a327cf0bb333a4741510559fcb37ca29` |
| Successful syscall log | `7302954331ccac8c434e3010a984b3a3aedb5690ee1591f72f864dc9616c7d95` |
