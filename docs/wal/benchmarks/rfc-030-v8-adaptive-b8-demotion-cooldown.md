# RFC 030 B8 Adaptive demotion cooldown and B7 steady guardrails

## B7 steady-state qualification

B7 passed the 2% paired-median throughput and CPU/put guardrails for both workloads. Five B6/B7 pairs per workload used V8 Adaptive, the candidate profile, 1 KiB values, and diagnostics disabled. Point16 used 80,000 puts. Batch64 used eight writers and 524,288 total puts.

| Workload | B6 puts/s | B7 puts/s | Paired throughput change | B6 CPU/put | B7 CPU/put | Paired CPU/put change |
|---|---:|---:|---:|---:|---:|---:|
| Point16 | 50,983 | 51,558 | +1.31% | 53.20 µs | 53.11 µs | −0.18% |
| Batch64/w8 | 610,812 | 611,478 | −0.10% | 4.17 µs | 4.21 µs | +1.01% |

The paired Batch64 CPU changes ranged from −1.61% to +2.17%. The comparison uses the paired median for the guardrail.

## B8 cooldown sweep

Five runs per setting used a fresh V8 Adaptive database at the candidate profile. Each run began with 5,000 Point1 puts, then issued 12 Batch64 bursts of eight writers × four calls. The following Point1 spans cycled through 32, 200, and 1,000 puts four times. The 32-put spans exercise transitions that remain below the 64-point demotion streak threshold. The longer spans provide eight full first-200 windows per run.

| Cooldown | First 200 puts/s | First 200 P99 | Demotion after Parallel admission | Activations / demotions | Rebase total | Mixed puts/s | Paired mixed throughput vs 50 ms | Mixed CPU/put |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 ms | 5,195 | 319 µs | 50.17 ms | 7 / 7 | 213 µs | 43,588 | baseline | 8.93 µs |
| 10 ms | 6,557 | 321 µs | 26.67 ms | 8 / 8 | 356 µs | 45,879 | +4.59% | 8.32 µs |
| 5 ms | 6,359 | 298 µs | 23.57 ms | 8 / 8 | 244 µs | 49,043 | +11.69% | 8.29 µs |
| 1 ms | 6,812 | 353 µs | 27.43 ms | 8 / 8 | 215 µs | 50,030 | +8.89% | 8.28 µs |
| 0 ms | 6,637 | 325 µs | 24.59 ms | 8 / 8 | 186 µs | 49,636 | +8.04% | 8.21 µs |

Values are per-setting medians across runs. First-200 throughput divides the total puts in the eight full windows by their total wall time. Each run's P99 value is the median of its eight window P99s. Demotion time is the median across observed demotions per run. Mixed throughput and CPU/put combine timed write windows after initial Point1 and exclude harness setup and between-window diagnostic collection. Diagnostic instrumentation and Point1 latency sampling were enabled for all five settings, so the mixed numbers characterize this instrumented workload.

The 5 ms setting had the strongest paired mixed-throughput result and the lowest first-200 P99 in this sweep. Reducing cooldown from 5 ms to 1 ms or 0 ms did not produce an earlier observed demotion. Demotion also depends on the write streak and I/O quiescence. This sweep retains the 50 ms production default and uses the bench-only environment variable to select a treatment.

```sh
TOYKV_WAL_V8_PROFILE=candidate TOYKV_WAL_V8_DATA_BACKEND=adaptive \
TOYKV_WAL_V8_ADAPTIVE_DIAG=1 TOYKV_BENCH_V8_DEMOTION_COOLDOWN_MS=5 \
  target/release/phase-change-bench "$fresh_path" batch64 --cooldown-mixed \
  --burst-writers 8 --burst-calls-per-writer 4 --expected-v8-data-backend adaptive
```

## Host and verification

All 45 runs used one GCP `c4-standard-16-lssd` VM in `us-central1-c` with two NVMe Local SSDs in RAID0 and ext4. The guest fetched and verified source commits `58a5fb9e` (B6), `70da37e7` (B7), and `78246f51` (B8), with no source patch.

The retained archive `b8-cooldown.tar.gz` has SHA-256 `e34ad560ccd76c766f5fcea23fb61db265a8e0465a9b4e5b1daecc5338f79e24`. The checksum, run plan, completion records, and all 45 result/metadata pairs were verified before teardown.

Cloud inventory confirmed removal of the VM, boot disk, temporary SSH rule, egress route, subnet, and VPC.
