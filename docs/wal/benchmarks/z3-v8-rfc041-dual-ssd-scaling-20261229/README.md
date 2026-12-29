# RFC 041 Z3 Independent Dual-SSD Scaling Report (`L2/L4 × 1/2 SSD`, 2026-12-29)

**Verdict: Single-SSD bandwidth saturation is largely ruled out as the primary limiter for `L2` and `L4` under this configuration (`C=1024`, `W_total=1024`, `P=4`), pointing to software-side scaling limits. However, the relative contributions of group-commit batching dilution (`ops/sync` `19.8–21.0 → 10.4–11.4`, doubled `fsync/1k ops`), per-lane fixed `wal_io_worker`/`FRONTIER` overhead, scheduling, and shared-state contention remain coupled and require follow-up decoupling (starting with an `L4` group-commit recovery experiment).**

Using two completely independent NVMe mounts (no RAID0, no shared `ext4` journal, exact `st_dev` placement verified per lane on every run), traffic split evenly `50/50` and per-SSD utilization dropped to **`56.6%–66.9%`** (`write_await_ms 0.021 ms`):
- **`L2` (`2SSD` vs `1SSD`)**: `T=10` **`+0.17%`** (`1/4` wins), `T=12` **`−0.86%`** (`2/4` wins).
- **`L4` (`2SSD` vs `1SSD`)**: `T=10` **`−0.77%`** (`1/4` wins), `T=12` **`+0.57%`** (`3/4` wins).
- **`L4` vs `L2` on `2SSD`**: `T=10` **`−6.07%`** (`0/4` wins, CPU/op `+14.52%`), `T=12` **`−5.23%`** (`0/4` wins, CPU/op `+11.37%`).

## Experimental Setup & Verification Metadata

- **Base commit**: `c2c66133a9459b0278b92a63ad037f925b0e7ea7` (`main`, immediately after PR #953).
- **Source patch**: [lane-dirs.patch](lane-dirs.patch) (SHA-256 `08dc547b2d47b563306f39c2c61301c3870e0c38b4bf55065453b900a8b583fd`) — `write-perf.rs`-only `--wal-v8-lane-dirs` flag forwarding to `LsmStorageOptions::wal_v8_lane_dirs`; zero WAL core changes.
- **Binaries**:
  - `release` (`--no-default-features --locked --release`): SHA-256 `9efcda4b8bef465d243d884d1b1f8f23304b9485030558120d67b3a856fea98b`
  - `bench` (`--features bench --locked --release`): SHA-256 `f5e3648528a5f55771ca98de07aabd9e2f9f080384405ccc91abf6da604f78d5`
- **Host / Storage / Toolchain**: `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPUs), kernel `7.0.0-1022-gcp` (`x86_64`), `rustc 1.101.0 (4fe83d837 2026-12-22)`.
  - `ssd0`: `/dev/nvme1n1` (`ext4 rw,noatime`, `st_dev = 66310`) mounted at `/mnt/ssd0`
  - `ssd1`: `/dev/nvme2n1` (`ext4 rw,noatime`, `st_dev = 66309`) mounted at `/mnt/ssd1`
  - Split script: [split_ssds.sh](split_ssds.sh) (stops RAID0, zeroes superblocks, formats and mounts both disks independently).
- **Matrix (40 ToyKV runs + 2 `fio` parity checks)**: fixed `C = 1024`, `W_total = 1024`, `P = 4`, 1 KiB values, 1 GiB segment / 2 GiB target SST, `2 s` steady window (`warmup = 0`), `latency-sample-every = 10`, CPUs `0–15`:
  - **A (`L2_1SSD`)**: `L = 2`, `W/lane = 512`, all lanes on `/mnt/ssd0`.
  - **B (`L2_2SSD`)**: `L = 2`, `W/lane = 512`, `l00 → ssd0`, `l01 → ssd1`.
  - **C (`L4_1SSD`)**: `L = 4`, `W/lane = 256`, all lanes on `/mnt/ssd0`.
  - **D (`L4_2SSD`)**: `L = 4`, `W/lane = 256`, `l00,l02 → ssd0`, `l01,l03 → ssd1`.
  - Per `T ∈ {10, 12}`: 4 Latin-square Release rounds (`16` Release runs) + 1 Diag round (`4` Diag runs with `--profile --mutex-lock-sample-every 64 --wal-cpu-attribution-sample-every 256`).
- **Off-repo archive verification**: `dualssd.tgz` SHA-256 `ba8ac2899874cea12f5f181319008ccff87df070d734a2262a1604ffd21973e1` (`OK`), [summary.json](summary.json) `complete: true` (`40/40`), [remote-exit.json](remote-exit.json) `failed: false` (`40/40`), all 40 `{result.json, run-metadata.json}` pairs verified (`rc = 0`, exact binary/patch SHA-256, and exact per-lane `st_dev` placement).
- **Cloud cleanup**: Terraform state empty; `instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`, and `routes` all verified absent.

## `fio` Parity Micro-Check (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| **`ssd0`** (`/dev/nvme1n1`) | 1,348.18 | 86,283.7 | 31.11 / 56.06 | 14.53 / 104.96 |
| **`ssd1`** (`/dev/nvme2n1`) | 1,406.48 | 90,015.0 | 31.01 / 63.23 | 12.78 / 100.86 |

Raw output is in [fio_summary.json](fio_summary.json).

## Release Results (4-Round Means)

### `T = 10`

| Arm | TPS | CPU/op (µs) | P50 / P99 / P99.9 (ms) | `wal_io_worker` CPU | `ssd0` (MiB/s / Util / QD / await ms) | `ssd1` (MiB/s / Util / QD / await ms) |
| --- | ---: | ---: | --- | ---: | --- | --- |
| **A (`L2_1SSD`)** | **407,067.6** | 25.524 | 2.422 / 4.062 / 5.495 | 138.51% | 1,133.8 / 72.7% / 2.21 / 0.023 | 0.0 / 0.0% / 0.00 / — |
| **B (`L2_2SSD`)** | **407,752.6** | 25.739 | 2.425 / 3.995 / 5.367 | 140.70% | 583.3 / 59.6% / 1.07 / 0.021 | 573.4 / 60.3% / 1.07 / 0.021 |
| **C (`L4_1SSD`)** | 385,975.7 | 29.262 | 2.561 / 4.416 / 5.380 | 211.68% | 1,314.4 / 76.9% / 3.12 / 0.022 | 0.0 / 0.0% / 0.00 / — |
| **D (`L4_2SSD`)** | 382,995.7 | 29.476 | 2.577 / 4.487 / 5.351 | 212.51% | 635.4 / 65.5% / 1.41 / 0.021 | 687.8 / 66.9% / 1.53 / 0.021 |

Paired deltas (`T=10`): `B/A` (`L2`: 2SSD/1SSD) **+0.17%** (`1/4` wins), CPU **+0.84%** · `D/C` (`L4`: 2SSD/1SSD) **−0.77%** (`1/4`), CPU **+0.73%** · `C/A` (`1SSD`: L4/L2) **−5.18%** (`0/4`), CPU **+14.64%** · `D/B` (`2SSD`: L4/L2) **−6.07%** (`0/4`), CPU **+14.52%** · `D/A` **−5.91%** (`0/4`), CPU **+15.48%**.

### `T = 12`

| Arm | TPS | CPU/op (µs) | P50 / P99 / P99.9 (ms) | `wal_io_worker` CPU | `ssd0` (MiB/s / Util / QD / await ms) | `ssd1` (MiB/s / Util / QD / await ms) |
| --- | ---: | ---: | --- | ---: | --- | --- |
| **A (`L2_1SSD`)** | **396,914.8** | 28.794 | 2.499 / 4.102 / 5.847 | 138.00% | 1,087.4 / 71.3% / 2.00 / 0.023 | 0.0 / 0.0% / 0.00 / — |
| **B (`L2_2SSD`)** | 393,491.0 | 29.050 | 2.534 / 4.078 / 5.772 | 139.24% | 553.2 / 56.6% / 0.96 / 0.021 | 546.8 / 56.6% / 0.96 / 0.021 |
| **C (`L4_1SSD`)** | 370,819.1 | 32.331 | 2.689 / 4.248 / 5.660 | 216.98% | 1,277.1 / 77.4% / 2.97 / 0.022 | 0.0 / 0.0% / 0.00 / — |
| **D (`L4_2SSD`)** | 372,916.0 | 32.355 | 2.668 / 4.326 / 5.370 | 218.53% | 653.8 / 66.3% / 1.44 / 0.021 | 637.8 / 65.4% / 1.38 / 0.021 |

Paired deltas (`T=12`): `B/A` (`L2`: 2SSD/1SSD) **−0.86%** (`2/4` wins), CPU **+0.89%** · `D/C` (`L4`: 2SSD/1SSD) **+0.57%** (`3/4`), CPU **+0.07%** · `C/A` (`1SSD`: L4/L2) **−6.57%** (`0/4`), CPU **+12.28%** · `D/B` (`2SSD`: L4/L2) **−5.23%** (`0/4`), CPU **+11.37%** · `D/A` **−6.05%** (`0/4`), CPU **+12.37%**.

## Diagnostic Batching & Wait Attribution (8 Runs)

Values in nanoseconds (`--wal-cpu-attribution-sample-every 256`). Combined wait mean and p99 are computed in [run_dualssd_scaling_z3.py](run_dualssd_scaling_z3.py) by summing `lane_admission_wait_wall_ns + sequencer_wait_wall_ns` per completed producer sample and then taking the mean and nearest-rank 99th percentile (`sorted_vals[ceil(0.99 * N) - 1]`).

| `T` | Arm | Diag TPS | `ops/sync` | `fsync/1k` | `frontier_writes` | `lane_wall` (mean / p99) | `seq_wall` (mean / p99) | `comb_wall` (mean / p99) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | **A (`L2_1SSD`)** | 379,399.7 | 20.39 | 49.036 | 37,211 | 1,149.16 / 21,466 | 507.25 / 821 | 1,656.41 / 22,009 |
| 10 | **B (`L2_2SSD`)** | 377,965.3 | 19.81 | 50.467 | 38,170 | 1,057.56 / 19,260 | 513.74 / 808 | 1,571.30 / 19,722 |
| 10 | **C (`L4_1SSD`)** | 359,415.3 | 11.38 | 87.911 | 63,228 | 905.72 / 11,467 | 535.63 / 860 | 1,441.35 / 13,492 |
| 10 | **D (`L4_2SSD`)** | 358,910.3 | 11.01 | 90.817 | 65,222 | 908.24 / 15,085 | 558.14 / 938 | 1,466.38 / 16,481 |
| 12 | **A (`L2_1SSD`)** | 356,165.0 | 20.97 | 47.677 | 33,976 | 1,179.46 / 18,787 | 532.59 / 847 | 1,712.04 / 19,406 |
| 12 | **B (`L2_2SSD`)** | 357,074.8 | 20.74 | 48.209 | 34,445 | 1,219.28 / 19,174 | 530.34 / 826 | 1,749.62 / 19,791 |
| 12 | **C (`L4_1SSD`)** | 339,654.9 | 10.55 | 94.752 | 64,398 | 1,142.81 / 17,363 | 617.41 / 1,001 | 1,760.22 / 19,263 |
| 12 | **D (`L4_2SSD`)** | 342,451.0 | 10.36 | 96.527 | 66,141 | 1,391.71 / 22,791 | 573.51 / 1,266 | 1,965.22 / 23,316 |

## Scope & Telemetry Caveats

1. **Diskstats / thread-tick sampling offset**: `run_dualssd_scaling_z3.py` slept `0.6 s` after spawning `write-perf` before taking baseline `/proc/diskstats` and thread-tick snapshots (`sample_dt_s ≈ 1.84 s` vs the `2.00 s` measurement window). As a result, `agg_bytes_per_op` in [runs.csv](runs.csv) divides sampled bytes by total `ops` and undercounts true bytes/op, so it is omitted from the summary tables above. In addition, **absolute `wal_io_worker_cpu_pct` values from this run must not be compared directly against PR #953** (only within-experiment comparisons across Arms A/B/C/D share the same sampling window).
2. **Tokio thread CPU column & next-runner fix**: `TOKIO_PREFIXES` in the runner did not match the process's Tokio worker `comm` names, so `tokio_worker_cpu_sum_pct` recorded `0.0%` (`wal_io_worker_cpu_pct` matched cleanly across all 40 runs). This does not affect TPS, latency, `process_cpu_us_per_op`, batching counters, wait latencies, or per-SSD utilization. Both the sampling-window alignment and the Tokio thread-name prefix match should be fixed in the next benchmark runner.
3. **Scope**: Single Z3 VM, `2 s` steady window (`warmup = 0`); diagnostic runs are excluded from Release performance tables.
4. **Archived artifacts**: [builds.json](builds.json), [fio_summary.json](fio_summary.json), [host-metadata.json](host-metadata.json), [lane-dirs.patch](lane-dirs.patch), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_dualssd_scaling_z3.py](run_dualssd_scaling_z3.py), [runs.csv](runs.csv), [split_ssds.sh](split_ssds.sh), and [summary.json](summary.json).
