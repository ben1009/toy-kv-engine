# RFC 034 U4.5: 165-run full-workload `sync_fdatasync` GCP validation (2026-12-07)

Follow-up to the [U4.4b kernel trace & clean-SSD report](rfc-034-u4-4b-fsync-trace-and-clean-ssd-gcp-20261207.md).

## Provenance and Environment

- **Source commit**: `4a180cd999b4eb71faba418c0bc90743c20d1925` (`main`, after PR #656)
- **`write-perf` SHA-256**: `1999fb123b79ab62debcb6ee73ac046f3bdd006e64ad6d9904ca4baac33917e0`
- **Local raw archive**: `bench-results/gcp-wal-u4-5-full-165-20261207/u4-5-full-matrix-165.tar.gz` (178,711 bytes), SHA-256 `9eee64976f7285ef3a9e36936a31e798a347c2483356fdcae2dd2081e90ac360`. The transferred archive checksum passed `sha256sum -c` verification against `bench-results/gcp-wal-u4-5-full-165-20261207/u4-5-full-matrix-165.tar.gz.sha256`, and both the archive and checksum metadata are retained locally.
- **GCP VM & Storage**: `c4-standard-16-lssd` (`us-central1-b`, 16 vCPUs, `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), image `ubuntu-2404-noble-amd64-v20261205` (Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`), `50 GB hyperdisk-balanced` boot disk, data volume on 2 x 375 GiB NVMe Local SSDs in RAID0 `/dev/md127` (512K chunk, `ext4`, `mount -o discard`).
- **Observed I/O metadata (all 165 runs)**: `wal_io_stable=true`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_coalesce_mode=dynamic`, `worker_critical_path_enabled=false`. Per-arm modes: `u4_4_segment` (`coordinator`, `io_uring`), `u4_4_wl_iouring_off` (`worker_local`, `io_uring`), `u4_4_wl_fdatasync_off` (`worker_local`, `sync_fdatasync`).

## 1. SSD qualification gate

`Segment`, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 45,522.1 | 52.03 | 11,621 | true |
| Point w=32 | 68,254.0 | 70.87 | 8,702 | true |

Both qualification workloads passed (`Point w=16 >= 45,000`, `Point w=32 >= 58,000`, `wal_io_stable=true`). Those thresholds were chosen to reject degraded-SSD hosts such as the U4.4 VM (~25–26k puts/s). While the single initial `Point w=16` qualification run (`45,522.1 puts/s`) was ~18% below the U4.2 `Segment` reference (`55,561 puts/s`), `Segment` `Point w=16` recovered to `53,433.1 puts/s` (and `Point w=32` reached `68,713.5 puts/s`) across the 5-repetition formal matrix, confirming healthy SSD behavior.

## 2. Benchmark plan and verification

Suite `v8-u4-5-fdatasync-full-165`: **11 workloads x 3 unprofiled arms x 5 counterbalanced repetitions = 165 planned runs** (`num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`; `wal_async_point` uses `--tokio-threads 2`; `wal_batch_concurrent` uses `--wal-batch-size 16` or `64`).

Pre-teardown verification passed locally: `summary.json` reports `complete=true` with `runs_planned=165`, `runs_started=165`, and `runs_completed=165`; `remote-exit.json` reports `failed=false` and `runs_started=165`; and all 165 planned run IDs in `benchmark-plan.json` have a valid `result.json` (`exit_code=0`, `wal_io_stable=true`) and matching `run-metadata.json`.

## 3. Median throughput, CPU/put, latency, and sync metrics

| Workload | A Segment puts/s (CPU us) | B io_uring OFF | C fdatasync OFF |
|---|---:|---:|---:|
| Point w=1 | 6,862.6 (76.30) | 6,546.4 (70.31) | 7,978.8 (52.98) |
| Point w=8 | 33,087.6 (46.76) | 30,062.9 (42.94) | 34,405.5 (40.25) |
| Point w=16 | 53,433.1 (54.04) | 46,340.9 (47.79) | 50,200.7 (46.98) |
| Point w=32 | 68,713.5 (71.76) | 65,947.1 (63.61) | 67,401.6 (62.02) |
| Point w=64 | 63,817.7 (71.39) | 62,361.8 (65.56) | 63,510.6 (63.88) |
| Point w=128 | 62,504.1 (71.87) | 61,597.9 (65.36) | 62,397.4 (63.44) |
| Async C32 | 78,021.8 (49.87) | 76,318.2 (46.53) | 75,701.5 (45.23) |
| Async C64 | 77,428.5 (54.11) | 74,908.0 (50.61) | 74,608.2 (48.90) |
| Async C128 | 76,621.7 (54.15) | 73,772.5 (50.89) | 75,750.9 (49.11) |
| Batch16 w=16 | 412,778.2 (7.40) | 381,363.6 (7.13) | 379,546.5 (7.02) |
| Batch64 w=16 | 631,580.3 (4.46) | 630,193.9 (4.41) | 630,677.7 (4.53) |

### Median latency (ms) and sync metrics

| Workload | Arm | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Point w=1 | A Segment | 0.129 | 0.240 | 0.619 | 0.911 | 100,000 | 1.00 | 145.7 |
| Point w=1 | B io_uring OFF | 0.139 | 0.252 | 0.739 | 1.022 | 100,000 | 1.00 | 152.8 |
| Point w=1 | C fdatasync OFF | 0.109 | 0.144 | 0.671 | 0.985 | 100,000 | 1.00 | 125.3 |
| Point w=8 | A Segment | 0.209 | 0.443 | 0.739 | 1.535 | 12,962 | 7.71 | 233.2 |
| Point w=8 | B io_uring OFF | 0.218 | 0.502 | 0.846 | 1.728 | 12,988 | 7.70 | 256.0 |
| Point w=8 | C fdatasync OFF | 0.189 | 0.461 | 0.900 | 1.468 | 12,899 | 7.75 | 225.0 |
| Point w=16 | A Segment | 0.250 | 0.606 | 0.846 | 1.332 | 11,766 | 8.50 | 159.2 |
| Point w=16 | B io_uring OFF | 0.278 | 0.711 | 1.032 | 1.778 | 11,948 | 8.37 | 180.6 |
| Point w=16 | C fdatasync OFF | 0.248 | 0.683 | 0.960 | 1.544 | 11,755 | 8.51 | 169.5 |
| Point w=32 | A Segment | 0.414 | 0.897 | 1.197 | 2.078 | 8,684 | 11.52 | 167.1 |
| Point w=32 | B io_uring OFF | 0.425 | 0.928 | 1.186 | 1.806 | 8,221 | 12.16 | 185.1 |
| Point w=32 | C fdatasync OFF | 0.408 | 0.945 | 1.211 | 1.737 | 8,392 | 11.92 | 176.8 |
| Point w=64 | A Segment | 0.893 | 2.120 | 3.045 | 4.543 | 9,440 | 10.59 | 166.0 |
| Point w=64 | B io_uring OFF | 0.902 | 2.171 | 3.066 | 4.845 | 8,789 | 11.38 | 181.1 |
| Point w=64 | C fdatasync OFF | 0.863 | 2.172 | 3.046 | 4.662 | 9,032 | 11.07 | 172.8 |
| Point w=128 | A Segment | 1.940 | 5.026 | 7.141 | 10.243 | 9,573 | 10.45 | 167.1 |
| Point w=128 | B io_uring OFF | 1.947 | 4.904 | 7.161 | 10.424 | 9,058 | 11.04 | 177.8 |
| Point w=128 | C fdatasync OFF | 1.932 | 4.942 | 7.148 | 10.298 | 9,308 | 10.74 | 173.0 |
| Async C32 | A Segment | 0.338 | 0.946 | 1.280 | 2.187 | 8,091 | 12.36 | 157.8 |
| Async C32 | B io_uring OFF | 0.337 | 0.861 | 1.167 | 1.798 | 7,835 | 12.76 | 167.6 |
| Async C32 | C fdatasync OFF | 0.327 | 0.959 | 1.318 | 2.125 | 8,103 | 12.34 | 161.7 |
| Async C64 | A Segment | 0.726 | 1.415 | 1.686 | 3.175 | 8,266 | 12.10 | 156.0 |
| Async C64 | B io_uring OFF | 0.763 | 1.394 | 1.760 | 3.143 | 7,962 | 12.56 | 167.2 |
| Async C64 | C fdatasync OFF | 0.750 | 1.478 | 1.885 | 3.190 | 8,120 | 12.32 | 165.8 |
| Async C128 | A Segment | 1.647 | 2.219 | 2.930 | 7.542 | 8,262 | 12.10 | 158.0 |
| Async C128 | B io_uring OFF | 1.702 | 2.428 | 2.980 | 7.371 | 7,970 | 12.55 | 170.7 |
| Async C128 | C fdatasync OFF | 1.690 | 2.341 | 2.877 | 7.184 | 8,184 | 12.22 | 161.3 |
| Batch16 w=16 | A Segment | 0.580 | 0.926 | 1.055 | 1.487 | 586 | 170.65 | 417.5 |
| Batch16 w=16 | B io_uring OFF | 0.621 | 0.952 | 1.057 | 1.740 | 415 | 240.96 | 622.8 |
| Batch16 w=16 | C fdatasync OFF | 0.617 | 1.020 | 1.281 | 1.654 | 532 | 187.97 | 494.6 |
| Batch64 w=16 | A Segment | 1.632 | 2.477 | 2.811 | 3.276 | 188 | 531.91 | 842.2 |
| Batch64 w=16 | B io_uring OFF | 1.594 | 2.244 | 2.609 | 2.812 | 187 | 534.76 | 851.3 |
| Batch64 w=16 | C fdatasync OFF | 1.608 | 2.359 | 2.690 | 3.075 | 179 | 558.66 | 885.8 |

## 4. Paired per-repetition medians (`wins/5`)

Lower is better for CPU/put, P50, and P99; higher is better for throughput.

| Workload | Comparison | Throughput | CPU/put | P50 Latency | P99 Latency |
|---|---|---:|---:|---:|---:|
| Point w=1 | C vs B | +22.34% (5/5) | -24.46% (5/5) | -21.38% (5/5) | -7.89% (4/5) |
| Point w=1 | C vs A | +16.71% (5/5) | -30.68% (5/5) | -15.46% (5/5) | +2.64% (2/5) |
| Point w=1 | B vs A | -4.61% (0/5) | -7.99% (5/5) | +7.82% (0/5) | +5.54% (2/5) |
| Point w=8 | C vs B | +9.78% (5/5) | -6.26% (5/5) | -12.72% (5/5) | +9.33% (2/5) |
| Point w=8 | C vs A | +3.98% (4/5) | -14.32% (5/5) | -9.60% (5/5) | +21.81% (1/5) |
| Point w=8 | B vs A | -7.27% (1/5) | -8.60% (5/5) | +4.42% (0/5) | +11.42% (1/5) |
| Point w=16 | C vs B | +10.22% (5/5) | -1.73% (5/5) | -11.83% (5/5) | -7.96% (3/5) |
| Point w=16 | C vs A | -7.07% (1/5) | -13.46% (5/5) | +0.26% (2/5) | +14.91% (0/5) |
| Point w=16 | B vs A | -11.63% (0/5) | -11.70% (5/5) | +8.96% (0/5) | +21.16% (0/5) |
| Point w=32 | C vs B | +2.21% (5/5) | -2.50% (5/5) | -4.91% (5/5) | +2.17% (1/5) |
| Point w=32 | C vs A | -1.39% (1/5) | -13.28% (5/5) | -1.51% (4/5) | +0.09% (2/5) |
| Point w=32 | B vs A | -3.92% (0/5) | -11.36% (5/5) | +2.38% (0/5) | -2.04% (4/5) |
| Point w=64 | C vs B | +1.61% (4/5) | -2.21% (5/5) | -3.27% (5/5) | +1.59% (2/5) |
| Point w=64 | C vs A | -0.58% (1/5) | -10.88% (5/5) | -2.60% (5/5) | +1.09% (2/5) |
| Point w=64 | B vs A | -2.41% (0/5) | -8.02% (5/5) | +0.85% (2/5) | +2.16% (2/5) |
| Point w=128 | C vs B | +0.74% (4/5) | -2.87% (5/5) | -0.98% (4/5) | +0.89% (2/5) |
| Point w=128 | C vs A | -0.47% (2/5) | -11.44% (5/5) | -0.74% (5/5) | +0.97% (2/5) |
| Point w=128 | B vs A | -0.58% (0/5) | -9.06% (5/5) | +0.59% (2/5) | -0.20% (3/5) |
| Async C32 | C vs B | -0.53% (1/5) | -3.10% (5/5) | -3.22% (5/5) | +10.80% (0/5) |
| Async C32 | C vs A | -2.22% (0/5) | -9.31% (5/5) | -3.02% (5/5) | +3.47% (1/5) |
| Async C32 | B vs A | -2.37% (0/5) | -6.71% (5/5) | +0.27% (1/5) | -6.62% (5/5) |
| Async C64 | C vs B | +1.04% (3/5) | -3.39% (5/5) | -1.77% (5/5) | +2.59% (2/5) |
| Async C64 | C vs A | -3.64% (0/5) | -9.31% (5/5) | +3.22% (0/5) | +6.65% (0/5) |
| Async C64 | B vs A | -3.10% (0/5) | -6.34% (4/5) | +5.94% (0/5) | +0.33% (2/5) |
| Async C128 | C vs B | +1.99% (5/5) | -3.44% (5/5) | -0.50% (4/5) | -6.66% (4/5) |
| Async C128 | C vs A | -1.29% (0/5) | -9.24% (5/5) | +2.80% (0/5) | -3.46% (4/5) |
| Async C128 | B vs A | -3.72% (0/5) | -6.16% (5/5) | +3.67% (0/5) | +5.20% (2/5) |
| Batch16 w=16 | C vs B | +1.06% (3/5) | -2.13% (5/5) | -5.34% (4/5) | +12.24% (2/5) |
| Batch16 w=16 | C vs A | -7.14% (0/5) | -4.27% (5/5) | +4.93% (0/5) | +12.49% (2/5) |
| Batch16 w=16 | B vs A | -8.16% (0/5) | -3.96% (5/5) | +11.23% (0/5) | +2.39% (1/5) |
| Batch64 w=16 | C vs B | +0.08% (3/5) | +2.90% (1/5) | +0.87% (2/5) | +7.21% (1/5) |
| Batch64 w=16 | C vs A | -0.36% (1/5) | +1.16% (2/5) | -2.72% (3/5) | +0.03% (2/5) |
| Batch64 w=16 | B vs A | -0.07% (1/5) | -1.81% (4/5) | -1.23% (3/5) | -2.62% (5/5) |

Win counts (`wins/5`) use unrounded JSON float values; pairs where raw precision differs from displayed rounding:
- `Batch16 w=16` `C vs B` `cpu_us`: `5/5` raw vs `4/5` at displayed precision.

## 5. Per-repetition raw results (all 165 runs)

<details>
<summary>Per-repetition throughput (puts/s) and P50 / P99 latency (ms) across all 11 workloads</summary>

### Point w=1

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 6,862.6 (0.129 / 0.654) | 6,546.4 (0.140 / 0.606) | 8,009.2 (0.109 / 0.671) |
| 2 | 6,681.1 (0.131 / 0.619) | 6,591.8 (0.138 / 0.654) | 8,010.7 (0.110 / 0.551) |
| 3 | 6,533.4 (0.130 / 0.765) | 6,292.4 (0.139 / 0.739) | 7,978.8 (0.109 / 0.709) |
| 4 | 7,358.7 (0.126 / 0.478) | 6,598.1 (0.139 / 0.759) | 7,959.4 (0.109 / 0.659) |
| 5 | 7,360.7 (0.126 / 0.474) | 6,231.5 (0.139 / 0.751) | 7,747.5 (0.109 / 0.692) |

### Point w=8

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 33,457.9 (0.209 / 0.703) | 30,062.9 (0.218 / 0.846) | 32,927.2 (0.191 / 1.184) |
| 2 | 33,979.3 (0.206 / 0.739) | 31,508.3 (0.218 / 0.823) | 34,589.6 (0.190 / 0.900) |
| 3 | 32,141.4 (0.211 / 0.736) | 32,176.6 (0.213 / 0.794) | 34,164.5 (0.188 / 0.923) |
| 4 | 33,087.6 (0.209 / 0.750) | 29,691.0 (0.218 / 0.958) | 34,405.5 (0.189 / 0.838) |
| 5 | 31,428.3 (0.213 / 0.897) | 29,232.7 (0.222 / 0.886) | 35,489.6 (0.187 / 0.761) |

### Point w=16

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 52,439.1 (0.255 / 0.826) | 46,340.9 (0.278 / 1.032) | 51,076.9 (0.245 / 0.949) |
| 2 | 54,017.0 (0.247 / 0.903) | 45,072.8 (0.282 / 1.094) | 50,200.7 (0.248 / 0.960) |
| 3 | 54,183.4 (0.250 / 0.846) | 48,819.1 (0.268 / 0.962) | 49,059.5 (0.256 / 0.972) |
| 4 | 53,433.1 (0.250 / 0.828) | 44,707.4 (0.280 / 1.122) | 47,760.4 (0.256 / 1.147) |
| 5 | 53,125.4 (0.251 / 0.859) | 48,007.8 (0.272 / 1.005) | 53,469.1 (0.239 / 0.905) |

### Point w=32

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 68,713.5 (0.414 / 1.194) | 65,008.0 (0.429 / 1.186) | 67,760.5 (0.408 / 1.163) |
| 2 | 68,155.7 (0.419 / 1.216) | 65,947.1 (0.425 / 1.191) | 67,401.6 (0.404 / 1.217) |
| 3 | 68,857.0 (0.408 / 1.197) | 66,160.6 (0.421 / 1.172) | 66,572.0 (0.412 / 1.304) |
| 4 | 69,989.4 (0.411 / 1.097) | 66,315.0 (0.421 / 1.200) | 66,541.6 (0.410 / 1.202) |
| 5 | 67,349.2 (0.422 / 1.245) | 65,340.3 (0.427 / 1.165) | 68,083.3 (0.404 / 1.211) |

### Point w=64

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 63,812.8 (0.896 / 2.941) | 62,273.1 (0.903 / 3.086) | 62,015.5 (0.894 / 3.135) |
| 2 | 63,526.6 (0.906 / 3.001) | 62,320.0 (0.894 / 3.066) | 63,382.7 (0.860 / 3.034) |
| 3 | 64,237.6 (0.893 / 3.066) | 62,506.0 (0.902 / 2.983) | 63,510.6 (0.873 / 3.159) |
| 4 | 63,817.7 (0.886 / 3.083) | 63,383.2 (0.879 / 2.998) | 64,240.7 (0.863 / 3.046) |
| 5 | 64,304.8 (0.886 / 3.045) | 62,361.8 (0.908 / 3.169) | 63,934.4 (0.861 / 3.024) |

### Point w=128

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 61,878.1 (1.940 / 7.340) | 61,579.7 (1.952 / 7.001) | 62,032.3 (1.932 / 7.063) |
| 2 | 62,703.6 (1.935 / 7.176) | 62,340.3 (1.924 / 7.161) | 62,405.9 (1.920 / 7.245) |
| 3 | 63,601.7 (1.910 / 6.913) | 61,597.9 (1.947 / 7.266) | 63,112.8 (1.892 / 7.148) |
| 4 | 62,160.5 (1.942 / 7.141) | 61,469.4 (1.954 / 7.232) | 62,397.4 (1.935 / 7.035) |
| 5 | 62,504.1 (1.947 / 7.108) | 62,194.4 (1.927 / 7.093) | 62,109.6 (1.933 / 7.197) |

### Async C32

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 76,952.5 (0.342 / 1.280) | 75,649.1 (0.343 / 1.155) | 75,244.8 (0.340 / 1.318) |
| 2 | 78,614.5 (0.339 / 1.264) | 76,318.2 (0.335 / 1.225) | 75,701.5 (0.324 / 1.427) |
| 3 | 77,947.8 (0.334 / 1.382) | 76,984.3 (0.337 / 1.154) | 76,737.7 (0.324 / 1.262) |
| 4 | 78,021.8 (0.335 / 1.325) | 76,157.9 (0.335 / 1.258) | 74,865.2 (0.332 / 1.392) |
| 5 | 78,205.6 (0.338 / 1.250) | 76,348.8 (0.342 / 1.167) | 76,489.2 (0.327 / 1.293) |

### Async C64

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 76,872.8 (0.728 / 1.686) | 72,639.3 (0.793 / 1.951) | 73,466.1 (0.772 / 1.885) |
| 2 | 77,307.3 (0.731 / 1.787) | 74,908.0 (0.763 / 1.760) | 74,300.0 (0.750 / 2.077) |
| 3 | 77,694.9 (0.715 / 1.589) | 75,619.0 (0.758 / 1.697) | 76,610.7 (0.735 / 1.695) |
| 4 | 77,428.5 (0.714 / 1.890) | 73,837.2 (0.767 / 1.897) | 74,608.2 (0.760 / 1.946) |
| 5 | 77,530.1 (0.726 / 1.658) | 75,994.4 (0.755 / 1.590) | 75,681.6 (0.749 / 1.733) |

### Async C128

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 76,497.7 (1.651 / 3.413) | 74,886.0 (1.695 / 2.897) | 76,378.0 (1.686 / 2.570) |
| 2 | 76,621.7 (1.642 / 2.930) | 73,772.5 (1.702 / 3.083) | 76,100.2 (1.688 / 2.877) |
| 3 | 76,737.7 (1.647 / 2.798) | 73,038.9 (1.726 / 3.068) | 75,750.9 (1.690 / 2.701) |
| 4 | 75,688.7 (1.649 / 3.206) | 73,424.0 (1.723 / 2.980) | 73,799.0 (1.719 / 2.911) |
| 5 | 77,827.3 (1.629 / 2.697) | 74,631.0 (1.688 / 2.847) | 75,162.8 (1.697 / 2.948) |

### Batch16 w=16

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 406,589.8 (0.597 / 1.004) | 381,363.6 (0.619 / 1.028) | 376,057.4 (0.626 / 1.315) |
| 2 | 422,646.8 (0.559 / 2.303) | 388,160.1 (0.621 / 1.901) | 405,982.9 (0.579 / 1.142) |
| 3 | 408,726.3 (0.583 / 1.961) | 351,332.8 (0.676 / 2.303) | 379,546.5 (0.620 / 1.281) |
| 4 | 424,833.5 (0.575 / 1.055) | 400,428.4 (0.609 / 1.057) | 399,919.7 (0.585 / 1.187) |
| 5 | 412,778.2 (0.580 / 1.010) | 372,544.4 (0.652 / 1.040) | 376,482.8 (0.617 / 1.480) |

### Batch64 w=16

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF |
|---:|---:|---:|---:|
| 1 | 633,506.0 (1.518 / 2.811) | 633,430.6 (1.594 / 2.737) | 627,077.1 (1.608 / 3.950) |
| 2 | 628,928.6 (1.598 / 3.114) | 631,555.6 (1.549 / 2.449) | 633,912.8 (1.481 / 2.626) |
| 3 | 631,580.3 (1.784 / 3.468) | 630,193.9 (1.592 / 2.727) | 630,677.7 (1.664 / 2.704) |
| 4 | 634,618.2 (1.634 / 2.667) | 620,240.1 (1.730 / 2.609) | 631,866.7 (1.590 / 2.667) |
| 5 | 622,431.3 (1.632 / 2.385) | 621,981.9 (1.612 / 2.338) | 620,198.3 (1.733 / 2.690) |

</details>

## 6. Conclusions and next steps

- **`sync_fdatasync` beats `Worker-local io_uring` across nearly the entire matrix**: On **paired per-repetition median `%` changes**, `C vs B` improves throughput on 10 of 11 workloads (`+0.08%` to `+22.34%`; only `Async C32` is `-0.53%`, `1/5`), with consistent gains at low/medium concurrency (`Point w=1`: `+22.34%`, `w=8`: `+9.78%`, `w=16`: `+10.22%`, `w=32`: `+2.21%`) and positive scaling at high concurrency (`Point w=64`: `+1.61%`, `w=128`: `+0.74%`, `Async C128`: `+1.99%`). (Note: direct comparison of absolute medians differs slightly on `Async C64` and `Batch16`, where `C` has slightly lower absolute medians than `B` despite positive paired medians of `+1.04%` and `+1.06%`.) CPU/put improves across all 9 Point and Async workloads (6 Point + 3 Async; `-1.73%` to `-24.46%` vs `io_uring`, `-9.24%` to `-30.68%` vs `Segment` on paired medians).
- **No worker-blocking collapse at `w=64` or `w=128`**: `C` stays within `-0.58%` (`Point w=64`) and `-0.47%` (`Point w=128`) of `Segment` throughput while cutting CPU/put by `-10.88%` and `-11.44%`, with P99 within `+1.09%` and `+0.97%`.
- **RFC 034 non-regression status (`Batch16` FAILS — not yet production-default ready)**:
  - `Batch16`: **FAILS** the RFC 034 Batch non-regression gate (`C vs A`: `-7.14%` throughput vs `-3%` threshold, `0/5`; CPU/put `-4.27%` passes).
  - `Batch64`: **PASSES** (`C vs A`: `-0.36%` throughput, `+1.16%` CPU/put).
  - Because `Batch16` fails the non-regression gate and `Segment` still leads `C` on `Point w=16` (`-7.07%`, `1/5`) and `Async C32..128` (`-1.29%` to `-3.64%`, `0/5`), `Worker-local + sync_fdatasync` is **not** yet qualified to replace `Segment` as the production default.
- **P99 tail regressions**: `C` exhibits P99 regressions on `Point w=8` (`+21.81%` vs `A`), `Point w=16` (`+14.91%` vs `A`), `Async C32` (`+10.80%` vs `B`), and `Batch16` (`+12.24%` vs `B`, `+12.49%` vs `A`).
- **Next steps**:
  1. **P0 — U4.3 Publication**: Shorten the durability cycle (e.g., closing the ~10 µs `Point w=16` sync-interval gap vs `Segment`).
  2. **P0 — DATA CQE ring-wait attribution**: Measure kernel-completion-to-worker-reap ring-wait during `fdatasync()` blocking on `Point w=8/16`, `Async C32`, and `Batch16` to resolve P99 tail regressions.
  3. **P1 — U4.6 global allocator, `Batch16` coalescing re-evaluation, and nested-lock audit**: Continue U4.6 in parallel to cut CPU/put further, re-evaluate coalescing for `Batch16` (`494.6 µs` vs `417.5 µs` sync interval), and audit the remaining nested-lock notification sites in `parallel.rs` independently.
  4. **Deferred**: Keep **Adaptive Hybrid** and **`SQPOLL`/`IOPOLL`** deferred unless targeted diagnostics show `sync_fdatasync` tail blocking cannot be resolved.

## 7. Teardown

The VM (`walbench-u45`), SSH firewall rule (`walbench-ssh-u45`), isolated VPC (`walbench-u3-vpc`), subnet (`walbench-u3-subnet`), and routes were destroyed and verified absent (`Listed 0 items`).
