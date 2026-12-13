# RFC 037 M1 durability primitives on GCP, 2026-12-13

**No two adjacent depths passed all RFC 037 §4.2 gates.** Arm C (`io_uring` `WRITE` with `RWF_DSYNC`) passed all gates at QD=1 (+69.72% throughput, -82.94% host CPU, -33.26% P99, -36.43% P99.9) and reached the ~672 MiB/s RAID0 write ceiling at QD=2 (+46.50% throughput, -86.55% host CPU), but P99 latency rose +87.82% at QD=2 (306.0 µs vs 161.6 µs). At QD=4, 8, and 16, all three arms converged at the ~670 MiB/s device write ceiling (+0.03% to +0.08% C/B throughput).

## Qualification and environment

This [RFC 037](../../../../rfcs/037-native-async-durability-primitives.md) M1 study ran on a disposable `us-central1-a` `c4-standard-16-lssd` host running Linux `7.0.0-1021-gcp` with two 375 GiB NVMe Local SSDs (`nvme0n1`, `nvme1n1`) on `/dev/md127` RAID0 (`ext4`, `rw,noatime,stripe=256`). All 175 runs used the same unpatched release binary (`durability-perf` with `bench` feature) built from commit `03cf0f4fdc3c3454e750a723889e9bf4f07a1771`.

- **Qualification Immediate (60/60 passed)**: A/B/C × QD 1/2/4/8/16 × 4/16 KiB × initialized/unwritten, 1 MiB each, `--submit-mode immediate`.
- **Qualification CQ Batch (40/40 passed)**: B/C × QD 1/2/4/8/16 × 4/16 KiB × initialized/unwritten, 1 MiB each, `--submit-mode cq-batch`.
- **Errors**: zero readback mismatches, token errors, I/O errors, or unexpected fallbacks across all 175 runs.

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

### Host CPU, tail latency, and RFC 037 §4.2 gates

| QD | Host CPU s/GiB (A / B / C) | C/B Host CPU | P99 µs (A / B / C) | C/B P99 | P99.9 µs (A / B / C) | C/B P99.9 (lower pairs) | §4.2 Gate |
| --- | --- | ---: | --- | ---: | --- | ---: | --- |
| 1 | 0.320 / 1.600 / 0.280 | -82.94% | 141.9 / 75.7 / 49.6 | -33.26% | 304.2 / 340.3 / 272.3 | -36.43% (5/5) | PASS |
| 2 | 0.370 / 1.070 / 0.160 | -86.55% | 161.9 / 161.6 / 306.0 | +87.82% | 303.2 / 387.0 / 331.3 | -14.47% (3/5) | FAIL (P99 > +5%) |
| 4 | 0.880 / 0.600 / 0.170 | -62.50% | 440.2 / 387.9 / 446.6 | +15.40% | 457.4 / 428.2 / 457.1 | +6.88% (1/5) | FAIL (MiB/s, P99, P99.9) |
| 8 | 0.040 / 0.350 / 0.150 | -36.36% | 509.8 / 522.2 / 505.7 | -3.20% | 531.7 / 558.4 / 517.5 | -7.55% (5/5) | FAIL (MiB/s +0.03%) |
| 16 | 0.050 / 0.350 / 0.090 | -64.29% | 1036.4 / 1006.0 / 997.7 | -0.43% | 1509.2 / 1054.7 / 1015.9 | -2.34% (4/5) | FAIL (MiB/s +0.03%) |

## Observations

1. **Device ceiling**: Both NVMe Local SSDs in RAID0 saturate at ~670 MiB/s for 16 KiB synchronous/DSYNC writes. Arm C reaches this ceiling at QD=2 (`672.25 MiB/s`), while Arm B requires QD=4 (`670.00 MiB/s`). Beyond QD=2, Arm C has no throughput headroom left to satisfy the +10% gate.
2. **Out-of-order sliding window**: At QD=8 and QD=16, `mean_group_depth` remained at `7.92` and `15.93`, `device_write_qd_estimate` reached `15.07` (C) / `13.54` (B), `ooo_completion_ratio` reached `0.464`–`0.465`, and `completion_distance` spanned `0..15`.
3. **Host CPU**: Arm C used 36%–87% less host busy CPU/GiB than Arm B across all five depths while issuing half as many `submit_syscalls` (`65,536` vs `131,072`). Because Arm C did not pass the two-adjacent-depth throughput/tail gate in M1, no `cq-batch` M1 sensitivity matrix or §4.3 follow-up matrix was run.

## Data and provenance

[Runs](runs.csv) contains all 175 qualification and M1 runs. [Comparisons](comparisons.csv) contains paired C/B and B/A medians across QD 1–16. The raw archive and temporary Terraform state remain outside Git.

| Artifact | Commit | SHA-256 |
| --- | --- | --- |
| durability-perf | 03cf0f4fdc3c3454e750a723889e9bf4f07a1771 | e81b1994be736d0c842302e79b2685294460ae93e399dc7a3d1de3187777c65a |
| rfc037-m1-results.tar.gz | — | 6dab4212cce1fe328461be6f0a3256e34e3bf3873ee4b1008e6cbe258de42939 |
