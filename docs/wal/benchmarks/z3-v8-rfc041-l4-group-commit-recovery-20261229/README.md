# RFC 041 Z3 Independent Dual-SSD `L4` Group-Commit Recovery Report (2026-12-29)

**Verdict: Restoring `L4` group-commit batching to `L2` parity (`ops/sync 10.55 → 19.86`, `fsync/1k 94.78 → 50.34`, `frontier_writes 67,933 → 36,222`) recovers only `+1.63%` TPS over baseline `L4` (`B`) — roughly one-quarter of the `−6.27%` `L4`-vs-`L2` gap (`A` vs `B`). The best coalesced `L4` arm (`D`: `L4_T20_W200`) still trails `L2` (`A`) by `−4.74%` TPS (`0/4` wins), `+12.24%` CPU/op, and `+5.67%` P99 latency, with `wal_io_worker` CPU barely dropping (`268.40% → 261.93%`, still `+88.25 pp` above `L2`'s `173.68%`) and rate-over-rate device write amplification still `+562.3 B/op` higher (`4,249.9` vs `3,687.6 B/op`). Group-commit batch dilution alone does not explain the `L4` scaling gap under this configuration.**

This experiment also fixes both telemetry issues disclosed in PR #954:
- **Steady-window sampling alignment**: `sample_dt_s` is estimated to lie within the `2.0 s` steady window (anchored by process spawn elapsed time `>= 0.65 s` and live worker thread counts, not synchronized to an explicit measurement-start signal from `write-perf`; spanning `1.00 s` nominal, actual `1.0131–1.0181 s` across all 30 runs), and `agg_bytes_per_op` uses rate-over-rate `(agg_mib_s × 1024²) / tps`.
- **Tokio worker CPU tracking**: `tokio-rt-worker` / `tokio-runtime-w` threads are now captured (`816.27%–849.90%` across Release runs; `write-perf` spawns 12 Tokio worker threads: 10 benchmark + 2 engine/PITR).

## Experimental Setup & Verification Metadata

- **Base commit**: `3e7840524ae21ef251012c002cfdad10d69e1d33` (`main`, immediately after PR #954).
- **Source patch**: [l4gc.patch](l4gc.patch) (SHA-256 `00cf094b93a2dac7c0fcc2845c3d6ad9cf49b26a27c47acd40594276cab5b349`) — isolated to:
  - `write-perf.rs`: `--wal-v8-lane-dirs` CLI flag forwarding to `LsmStorageOptions::wal_v8_lane_dirs`.
  - `leader.rs`: `TOYKV_WAL_V8_COALESCING=point-target<1..=64>`, `WalV8WorkerCoalesceMode::FixedUs { us, unconditional }`, `TOYKV_WAL_V8_WORKER_COALESCE_US`, and `TOYKV_WAL_V8_WORKER_COALESCE_UNCONDITIONAL`.
- **Binaries** (reused across all arms per suite, see [builds.json](builds.json)):
  - `release` (`--no-default-features --locked --release`, `55.39 s`): SHA-256 `55f16d0f9f65275a82edfdf0094db728519425a95d3bdd7bc836bf7e87a96814`
  - `bench` (`--features bench --locked --release`, `40.3 s`): SHA-256 `fcc6f379d9aadb9a6a20fe15d765e5395489d8305527b76c3a3db44669e9fda0`
- **Host / Storage / Toolchain** (see [host-metadata.json](host-metadata.json)): `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPUs), kernel `7.0.0-1022-gcp` (`x86_64`), `rustc 1.101.0 (4fe83d837 2026-12-22)`.
  - `ssd0`: `/dev/nvme1n1` (`ext4 rw,noatime`, `st_dev = 66310`) mounted at `/mnt/ssd0`
  - `ssd1`: `/dev/nvme2n1` (`ext4 rw,noatime`, `st_dev = 66309`) mounted at `/mnt/ssd1`
  - Split script: [split_ssds.sh](split_ssds.sh) (stops RAID0, zeroes superblocks, formats and mounts both disks independently).
- **Matrix (30 ToyKV runs + 2 `fio` parity checks)**: fixed `2SSD` (`l00[,l02] → ssd0`, `l01[,l03] → ssd1`), `T = 10`, `W_total = 1024`, `P = 4`, `C = 1024`, 1 KiB values, 1 GiB segment / 2 GiB target SST, `2 s` steady window (`warmup = 0`), `latency-sample-every = 10`, CPUs `0–15`:
  - **A (`L2_2SSD_base`)**: `L = 2`, `W/lane = 512`, default coalescing.
  - **B (`L4_2SSD_base`)**: `L = 4`, `W/lane = 256`, default coalescing.
  - **C (`L4_T16_W100`)**: `L = 4`, `W/lane = 256`, `point-target16`, `100 µs` bounded wait (`has_more_admitted`).
  - **D (`L4_T20_W200`)**: `L = 4`, `W/lane = 256`, `point-target20`, `200 µs` bounded wait (`has_more_admitted`).
  - **E (`L4_T24_W300`)**: `L = 4`, `W/lane = 256`, `point-target24`, `300 µs` bounded wait (`has_more_admitted`).
  - **F (`L4_T20_W200_unc`)**: `L = 4`, `W/lane = 256`, `point-target20`, `200 µs` unconditional wait (`TOYKV_WAL_V8_WORKER_COALESCE_UNCONDITIONAL=1`).
  - 4 Latin-square Release rounds (`24` Release runs) + 1 Diag round (`6` Diag runs with `--profile --mutex-lock-sample-every 64 --wal-cpu-attribution-sample-every 256`).
- **Off-repo archive verification**: `l4gc.tgz` SHA-256 `25af340d81cac3ed3800bf1a39fd387ad2c04ebfae63dcb7a293acedc3514cf5` (`OK`), [summary.json](summary.json) `complete: true` (`30/30`), [remote-exit.json](remote-exit.json) `failed: false` (`30/30`), all 30 `{result.json, run-metadata.json}` pairs verified (`rc = 0`, exact binary/patch SHA-256, exact per-lane `st_dev` placement, `wal_io_worker_count == lanes`, and steady-window telemetry).
- **Cloud cleanup**: Terraform state empty; `instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`, and `routes` all verified absent.

## `fio` Parity Micro-Check (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| **`ssd0`** (`/dev/nvme1n1`) | 1,452.07 | 92,932.4 | 29.11 / 55.55 | 13.35 / 104.96 |
| **`ssd1`** (`/dev/nvme2n1`) | 1,334.89 | 85,432.7 | 30.87 / 64.77 | 15.29 / 108.03 |

Raw output is in [fio_summary.json](fio_summary.json).

## Release Results (4-Round Means)

| Arm | TPS | CPU/op (µs) | P50 / P99 / P99.9 (ms) | `dt` (s) | `wal_io_worker` CPU | Tokio CPU | `ssd0` (MiB/s / Util / QD / await ms) | `ssd1` (MiB/s / Util / QD / await ms) | `B/op` |
| --- | ---: | ---: | --- | ---: | ---: | ---: | --- | --- | ---: |
| **A (`L2_2SSD_base`)** | **409,910.8** | **25.564** | 2.414 / 3.982 / 4.838 | 1.013 | 173.68% | 846.95% | 716.1 / 73.0% / 1.30 / 0.021 | 725.5 / 73.2% / 1.32 / 0.021 | 3,687.6 |
| **B (`L4_2SSD_base`)** | 384,219.0 | 29.505 | 2.576 / 4.385 / 5.076 | 1.015 | 268.40% | 825.89% | 846.3 / 83.5% / 1.89 / 0.021 | 819.1 / 83.5% / 1.84 / 0.021 | 4,545.6 |
| **C (`L4_T16_W100`)** | 388,217.9 | 28.994 | 2.548 / 4.304 / 5.123 | 1.016 | 262.40% | 827.58% | 819.7 / 82.1% / 1.84 / 0.021 | 778.1 / 82.1% / 1.77 / 0.021 | 4,315.8 |
| **D (`L4_T20_W200`)** | 390,472.7 | 28.694 | 2.537 / 4.208 / 5.036 | 1.016 | 261.93% | 826.65% | 780.8 / 82.7% / 1.78 / 0.021 | 801.8 / 83.4% / 1.83 / 0.021 | 4,249.9 |
| **E (`L4_T24_W300`)** | 387,638.2 | 28.800 | 2.550 / 4.273 / 4.972 | 1.016 | 260.33% | 820.63% | 807.2 / 83.2% / 1.84 / 0.021 | 770.9 / 82.1% / 1.83 / 0.022 | 4,268.8 |
| **F (`L4_T20_W200_unc`)** | 383,521.5 | 28.906 | 2.581 / 4.338 / 5.049 | 1.016 | 252.57% | 822.93% | 745.4 / 80.3% / 1.70 / 0.021 | 793.1 / 81.2% / 1.79 / 0.021 | 4,206.4 |

### Paired Deltas (Mean Ratios & Round Wins)

| Comparison | TPS Delta (wins, median, range) | CPU/op | P50 | P99 | P99.9 |
| --- | --- | ---: | ---: | ---: | ---: |
| **B vs A** (`L4_base` vs `L2_base`) | **−6.27%** (`0/4`, med `−6.82%`, `[−6.94%, −4.48%]`) | +15.41% | +6.72% | +10.11% | +4.92% |
| **C vs B** (`T16/100µs` vs `L4_base`) | +1.04% (`3/4`, med `+1.26%`, `[−0.54%, +2.23%]`) | −1.73% | −1.07% | −1.85% | +0.91% |
| **C vs A** (`T16/100µs` vs `L2_base`) | **−5.29%** (`0/4`, med `−5.19%`, `[−6.02%, −4.74%]`) | +13.42% | +5.58% | +8.08% | +5.88% |
| **D vs B** (`T20/200µs` vs `L4_base`) | **+1.63%** (`3/4`, med `+1.92%`, `[−0.31%, +3.02%]`) | −2.75% | −1.51% | −4.03% | −0.79% |
| **D vs A** (`T20/200µs` vs `L2_base`) | **−4.74%** (`0/4`, med `−4.14%`, `[−7.11%, −3.55%]`) | +12.24% | +5.11% | +5.67% | +4.09% |
| **E vs B** (`T24/300µs` vs `L4_base`) | +0.89% (`3/4`, med `+0.92%`, `[−0.47%, +2.24%]`) | −2.39% | −1.02% | −2.56% | −2.05% |
| **E vs A** (`T24/300µs` vs `L2_base`) | **−5.43%** (`0/4`, med `−5.04%`, `[−7.26%, −4.37%]`) | +12.65% | +5.63% | +7.29% | +2.77% |
| **F vs B** (`T20/200µs_unc` vs `L4_base`) | −0.18% (`2/4`, med `+0.12%`, `[−1.82%, +0.90%]`) | −2.03% | +0.19% | −1.08% | −0.53% |
| **F vs A** (`T20/200µs_unc` vs `L2_base`) | **−6.44%** (`0/4`, med `−6.31%`, `[−7.14%, −5.98%]`) | +13.07% | +6.93% | +8.93% | +4.36% |

## Diagnostic Batching & Wait Attribution (6 Runs)

Values in nanoseconds (`--wal-cpu-attribution-sample-every 256`). Combined wait mean and p99 are computed in [run_l4_gc_z3.py](run_l4_gc_z3.py) by summing `lane_admission_wait_wall_ns + sequencer_wait_wall_ns` per completed producer sample and then taking the mean and nearest-rank 99th percentile (`sorted_vals[ceil(0.99 * N) - 1]`).

| Arm | Diag TPS | `ops/sync` | `fsync/1k` | `frontier_writes` | `lane_wall` (mean / p99) | `seq_wall` (mean / p99) | `comb_wall` (mean / p99) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **A (`L2_2SSD_base`)** | 383,131.8 | 20.08 | 49.790 | 38,157 | 990.25 / 17,097 | 517.83 / 805 | 1,508.08 / 17,664 |
| **B (`L4_2SSD_base`)** | 358,223.8 | 10.55 | 94.776 | 67,933 | 1,159.65 / 15,930 | 563.25 / 950 | 1,722.90 / 16,584 |
| **C (`L4_T16_W100`)** | 357,843.9 | 16.34 | 61.206 | 43,825 | 982.74 / 18,388 | 552.30 / 943 | 1,535.03 / 19,192 |
| **D (`L4_T20_W200`)** | 359,724.3 | **19.86** | **50.344** | **36,222** | 969.13 / 17,213 | 572.45 / 1,107 | 1,541.58 / 17,885 |
| **E (`L4_T24_W300`)** | 354,480.2 | 21.68 | 46.129 | 32,720 | 978.33 / 15,879 | 525.85 / 863 | 1,504.18 / 16,736 |
| **F (`L4_T20_W200_unc`)** | 354,673.1 | 21.33 | 46.890 | 33,278 | 914.62 / 14,991 | 545.76 / 979 | 1,460.39 / 15,544 |

## Key Findings & Remaining Hypotheses

1. **Coalescing successfully restored `L4` batching metrics without blowing up tail latency**: `D` (`L4_T20_W200`) matched `A` (`L2_2SSD_base`) on `ops/sync` (`19.86` vs `20.08`), `fsync/1k` (`50.344` vs `49.790`), and `frontier_writes` (`36,222` vs `38,157`), while trimming `L4` P99 by `−4.03%` vs `B`. Unconditional waiting (`F`) slightly hurt TPS (`−0.18%` vs `B`) despite reducing `ops/sync` waste further (`21.33`).
2. **Residual `L4`-vs-`L2` gap dominates**: Even at matched batching (`D` vs `A`), `L4` still ran **`−4.74%` slower**, spent **`+88.25 pp` more `wal_io_worker` CPU** (`261.93%` vs `173.68%`), wrote **`+562.3 B/op` more** to the devices (`4,249.9` vs `3,687.6 B/op`), drove **`+41.7%` more aggregate write IOPS** (`171,707.8` vs `121,189.0`, from [runs.csv](runs.csv)), and kept Tokio CPU slightly lower (`826.65%` vs `846.95%`).
3. **Hypotheses to profile next** (not yet decoupled by this experiment):
   - **4 KiB page-packing fragmentation / partial-page rewrites** across twice as many independent lane segments (explaining the persistent `+562.3 B/op` and higher IOPS even when `frontier_writes` matched `L2`).
   - **Per-lane fixed `io_uring` / coordinator loop overhead** (`wal_io_worker` CPU remained `~260%` for 4 workers vs `~174%` for 2 workers despite halving `sync_count`).
   - **CPU scheduling / contention** across 10+2 Tokio workers + 4 `wal-io-worker` threads sharing 16 vCPUs without CPU affinity pinning.
4. **Scope caveats**: Single Z3 VM, `2 s` steady window (`warmup = 0`), diagnostic runs excluded from Release performance tables, and `D` vs `A` comparisons hold `T = 10` fixed.
5. **Archived artifacts**: [builds.json](builds.json), [fio_summary.json](fio_summary.json), [host-metadata.json](host-metadata.json), [l4gc.patch](l4gc.patch), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_l4_gc_z3.py](run_l4_gc_z3.py), [runs.csv](runs.csv), [split_ssds.sh](split_ssds.sh), and [summary.json](summary.json).
