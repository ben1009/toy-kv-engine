# RFC 037 M1 durability primitives on GCP, 2026-12-13

**No two adjacent depths passed all RFC 037 §4.2 gates, but Arm C showed strong low-QD throughput and process CPU gains.** Arm C (`io_uring` `WRITE` with `RWF_DSYNC`) met the throughput and tail-latency thresholds at QD=1 (+69.72% throughput, -33.26% P99, -36.43% P99.9, with host CPU and kernel attribution **inconclusive**), and reached the ~672 MiB/s RAID0 write ceiling at QD=2 (+46.50% throughput, -77.57% process CPU), while P99 latency rose +87.82% at QD=2 (306.0 µs vs 161.6 µs). At QD=4, 8, and 16, all three arms converged at the ~670 MiB/s device write ceiling (+0.03% to +0.08% C/B throughput).

> [!WARNING]
> **Host CPU accounting is inconclusive.** `host_busy_seconds_per_gib` (from `/proc/stat`) is lower than `process_cpu_seconds_per_gib` in 60 of the 75 M1 runs (for example, `m1-074` reports 0.040 host vs 0.8025 process s/GiB), and separate `io-wq` / JBD2 CPU attribution was not collected in M1. Per [RFC 037 §4.1–§4.2](../../../../rfcs/037-native-async-durability-primitives.md#41-cpu-accounting), host CPU savings are not confirmed and QD=1 is marked **INCONCLUSIVE** rather than PASS.

## Qualification and environment

This [RFC 037](../../../../rfcs/037-native-async-durability-primitives.md) M1 study ran on a disposable `us-central1-a` `c4-standard-16-lssd` host running Linux `7.0.0-1021-gcp` with two 375 GiB NVMe Local SSDs (`nvme0n1`, `nvme1n1`) on `/dev/md127` RAID0 (`ext4`, `rw,noatime,stripe=256`). All 175 runs used the same unpatched release binary (`durability-perf` with `bench` feature) built from commit `03cf0f4fdc3c3454e750a723889e9bf4f07a1771`.

- **Qualification Immediate (60/60 passed)**: A/B/C × QD 1/2/4/8/16 × 4/16 KiB × initialized/unwritten, 1 MiB each, `--submit-mode immediate`.
- **Qualification CQ Batch (40/40 passed)**: B/C × QD 1/2/4/8/16 × 4/16 KiB × initialized/unwritten, 1 MiB each, `--submit-mode cq-batch`.
- **Verification boundaries**: zero readback mismatches, token errors, I/O errors, or benchmark-level fallbacks occurred across all 175 runs. Successful CQEs and direct readback verify data integrity and absence of benchmark fallback, but cannot exclude internal kernel/filesystem fallback or prove physical flush parallelism (`device_write_qd_estimate` is derived from `/sys/block/*/stat` write-time deltas).

## M1 unprofiled performance (16 KiB × 1 GiB initialized, immediate mode)

Five rounds rotated arm order within each QD (`[a,b,c]`, `[b,c,a]`, `[c,a,b]`, `[a,c,b]`, `[b,a,c]`). Each cell wrote 65,536 groups (1 GiB measured) after a 1 MiB disjoint warm-up and FIEMAP extent verification. Values below are five-round medians; paired changes are medians of within-round percentages `100 × (candidate / baseline − 1)`.

### Throughput, device write QD, and out-of-order execution

| QD | Arm A (MiB/s) | Arm B (MiB/s) | Arm C (MiB/s) | C/B Median | B/A Median | Dev QD (A / B / C) | Group QD (A / B / C) | OOO Ratio (A / B / C) | Dist P99 / Max (C) |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- | --- | ---: |
| 1 | 371.11 | 227.74 | 390.31 | +69.72% | -37.40% | 0.816 / 0.477 / 0.815 | 0.961 / 0.897 / 0.960 | 0.000 / 0.000 / 0.000 | 0 / 0 |
| 2 | 656.66 | 455.51 | 672.25 | +46.50% | -30.96% | 1.644 / 0.911 / 1.627 | 1.934 / 1.877 / 1.937 | 0.033 / 0.0003 / 0.006 | 0 / 1 |
| 4 | 668.17 | 670.00 | 659.76 | +0.08% | +0.22% | 3.558 / 2.101 / 3.394 | 3.931 / 3.876 / 3.930 | 0.285 / 0.064 / 0.101 | 3 / 3 |
| 8 | 670.37 | 670.39 | 670.58 | +0.03% | -0.02% | 7.469 / 6.144 / 7.344 | 7.931 / 7.921 / 7.922 | 0.552 / 0.248 / 0.262 | 7 / 7 |
| 16 | 670.69 | 670.43 | 670.68 | +0.03% | -0.03% | 15.393 / 13.541 / 15.069 | 15.917 / 15.926 / 15.929 | 0.821 / 0.465 / 0.464 | 15 / 15 |

### Process CPU, host CPU (inconclusive), tail latency, and RFC 037 §4.2 gates

| QD | Process CPU s/GiB (A / B / C) | C/B Process CPU | Host CPU s/GiB (A / B / C, inconclusive) | P99 µs (A / B / C) | C/B P99 | P99.9 µs (A / B / C) | C/B P99.9 (lower pairs) | §4.2 Gate |
| --- | --- | ---: | --- | --- | ---: | --- | --- | --- |
| 1 | 0.417 / 2.131 / 0.397 | -81.08% | 0.320 / 1.600 / 0.280 | 141.9 / 75.7 / 49.6 | -33.26% | 304.2 / 340.3 / 272.3 | -36.43% (5/5) | INCONCLUSIVE (CPU/attribution) |
| 2 | 0.485 / 1.356 / 0.303 | -77.57% | 0.370 / 1.070 / 0.160 | 161.9 / 161.6 / 306.0 | +87.82% | 303.2 / 387.0 / 331.3 | -14.47% (3/5) | FAIL (P99 > +5%) |
| 4 | 0.575 / 0.946 / 0.327 | -65.40% | 0.880 / 0.600 / 0.170 | 440.2 / 387.9 / 446.6 | +15.40% | 457.4 / 428.2 / 457.1 | +6.88% (1/5) | FAIL (MiB/s, P99, P99.9) |
| 8 | 0.676 / 0.683 / 0.305 | -55.38% | 0.040 / 0.350 / 0.150 | 509.8 / 522.2 / 505.7 | -3.20% | 531.7 / 558.4 / 517.5 | -7.55% (5/5) | FAIL (MiB/s +0.03%) |
| 16 | 0.803 / 0.594 / 0.281 | -52.81% | 0.050 / 0.350 / 0.090 | 1036.4 / 1006.0 / 997.7 | -0.43% | 1509.2 / 1054.7 / 1015.9 | -2.34% (4/5) | FAIL (MiB/s +0.03%) |

### Write and sync latency breakdown (5-round medians, µs)

Per RFC 037 §4, `runs.csv` records `write_ns` (`write_p50_us`, `write_p99_us`, `write_p999_us`) for all arms and `sync_ns` (`sync_p50_us`, `sync_p99_us`, `sync_p999_us`) for Arms A and B.

| QD | Durable P50 (A / B / C) | Write P50 (A / B / C) | Write P99 (A / B / C) | Sync P50 (A / B) | Sync P99 (A / B) |
| --- | --- | --- | --- | --- | --- |
| 1 | 38.5 / 59.9 / 36.7 | 37.9 / 38.9 / 36.7 | 141.2 / 50.8 / 49.6 | 0.5 / 20.9 | 2.1 / 35.8 |
| 2 | 41.4 / 65.1 / 36.1 | 40.7 / 37.5 / 36.1 | 161.2 / 55.1 / 306.0 | 0.6 / 25.5 | 2.9 / 39.5 |
| 4 | 46.5 / 72.5 / 42.8 | 45.6 / 41.3 / 42.8 | 439.2 / 355.4 / 446.6 | 0.8 / 32.4 | 5.7 / 44.4 |
| 8 | 55.3 / 81.1 / 42.6 | 54.1 / 45.0 / 42.6 | 508.6 / 490.1 / 505.7 | 0.9 / 23.8 | 6.5 / 182.0 |
| 16 | 431.6 / 366.8 / 454.6 | 430.1 / 325.5 / 454.6 | 1035.0 / 971.0 / 997.7 | 1.1 / 31.5 | 8.1 / 191.6 |

## Observations and next steps

1. **Device ceiling and process CPU**: Both NVMe Local SSDs in RAID0 saturate at ~670 MiB/s for 16 KiB writes. Arm C reaches this ceiling at QD=2 (`672.25 MiB/s`), while Arm B requires QD=4 (`670.00 MiB/s`). Even at saturation (QD=4/8/16), Arm C reduces `process_cpu_seconds_per_gib` by 52.8%–65.4% with one SQE per group (`65,536` vs `131,072` `submit_syscalls`).
2. **Cross-QD comparison (exploratory)**: Comparing 5-round medians at similar throughput (not a controlled equal-throughput pair), `C/QD2` (`672.25 MiB/s`) achieved ~21.1% lower P99 (`306.0` vs `387.9 µs`), ~22.6% lower P99.9 (`331.3` vs `428.2 µs`), and ~68.0% lower process CPU (`0.303` vs `0.946 s/GiB`) than `B/QD4` (`670.00 MiB/s`) at half the logical QD.
3. **Out-of-order sliding window**: At QD=8 and QD=16, `mean_group_depth` remained at `7.92` and `15.93`, `device_write_qd_estimate` reached `15.07` (C) / `13.54` (B), `ooo_completion_ratio` reached `0.464`–`0.465`, and `completion_distance` spanned `0..15`.
4. **Follow-up diagnostics (before any WAL proposal)**: Keep RFC 037 open and run targeted diagnostics covering: (a) equal-throughput paced B/C comparison, (b) controlled `C/QD2` vs `B/QD4`, (c) `cq-batch` syscall sensitivity, (d) `io-wq`/ext4/block tracing to explain the QD=2 P99 spike (`306.0 µs`, while P50 `36.1 µs` and P99.9 `331.3 µs` are lower than B), and (e) host CPU accounting verification.

## Data and provenance

[Runs](runs.csv) contains all 175 qualification and M1 runs (including per-run `write_*` and `sync_*` latencies). [Comparisons](comparisons.csv) contains paired C/B and B/A medians across QD 1–16. The raw archive and temporary Terraform state remain outside Git.

| Artifact | Commit | SHA-256 |
| --- | --- | --- |
| durability-perf | 03cf0f4fdc3c3454e750a723889e9bf4f07a1771 | e81b1994be736d0c842302e79b2685294460ae93e399dc7a3d1de3187777c65a |
| rfc037-m1-results.tar.gz | — | 6dab4212cce1fe328461be6f0a3256e34e3bf3873ee4b1008e6cbe258de42939 |
