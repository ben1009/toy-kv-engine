# Z3 Single-SSD Step 3 Verification — PR #870 + PR #871 (`bb4a74f9` vs `b4ef08bf`)

Same-host A/B/C verification on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD) comparing:

- **Arm A (`bb4a74f9`)**: RFS10.1 baseline (`DEFAULT_V8_NATIVE_PREP_PERMITS = 4`, pre-Step-2 worker path)
- **Arm B (`b4ef08bf`)**: PR #870 (`DEFAULT_V8_NATIVE_PREP_PERMITS = 16`, `MAX_UNCLAIMED_CREDIT_GRANTS = 64`, `W=1024` support) + PR #871 (compact packable payload, worker 4 KiB `DirectBuf` pool, policy-grouped batch placement, `DRAIN_BUDGET = 128`, tail-only zeroing)

## Key Finding

Step 2 (PR #871) delivered strong worker CPU, lock-contention, Tokio CPU, and memory reductions, while PR #870's `DEFAULT_V8_NATIVE_PREP_PERMITS = 4 → 16` inadvertently eliminated the accidental `P=4` coalescing wave:

- **Step 2 wins (`pure_wal_diag`, `C512 / 1 KiB`, `2.0s`)**:
  - `worker_deferred_placement_cpu_ns`: `548.8 ms → 342.8 ms` (**−37.5%**)
  - `worker_deferred_allocator_busy_retries`: `2,394 → 790` (**−67.0%**)
  - `worker_packed_encode_cpu_ns`: `183.4 ms → 162.6 ms` (**−11.4%**)
  - Tokio worker CPU sum: `683.7% → 591.4%` (**−92.3%** of a core on pure WAL formal); `678.4% → 625.0%` (**−53.4%** on PITR 1 KiB formal)
  - Peak RSS: `689 → 646 MiB` (pure WAL formal); `1,466 → 1,329 MiB` (**−137 MiB** on PITR 1 KiB formal)
- **`P=4 → P=16` wave collapse (`pure_wal_diag`, `C512 / 1 KiB`, `2.0s`)**:
  - `native_preparation_wait_ns`: `296.94 s → 0.085 s` (**−99.97%**)
  - Event-sampled average in-flight tickets: `163.12 → 80.45` (**−50.7%**)
  - Average `commit_buffers / commit_groups`: `53.47 → 30.30` (**−43.3%**)
  - `commit_groups` (`fdatasync` / `frontier`): `8,647 → 13,185` (**+52.5%**)
  - `worker_solo_deferred_data_frames`: `5,501 (1.19%) → 19,131 (4.79%)` (**3.48×**)
  - `worker_data_sqes_submitted`: `23,831 → 52,624` (**2.21×**)
  - `cqe_count`: `41,126 → 78,995` (**1.92×**)
  - `worker_deferred_stamp_cpu_ns`: `2.8 ms → 21.0 ms` (**7.4×** due to solo re-encoding)
- **Net TPS effect**: The `1.5×` fsync, `2.2×` SQE, `1.9×` CQE, and `3.5×` solo-frame increase masked Step 2's per-page savings and lowered formal TPS (`254,336 → 202,090` pure WAL `C512 / 1 KiB`, `217,905 → 199,808` PITR `hard_link` `C512 / 1 KiB`).

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, kernel `7.0.0-1022-gcp`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime`
- **Source commits** (clean detached checkouts, zero source patches):
  - Arm A: `bb4a74f958812113b0c91db7ae40a41d3003e031`
  - Arm B: `b4ef08bf34bf995c0662d0c96f95d982f3fb7edd`
- **Builds** (see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=e1c524c511a432d0560d124f8e12d0ba7bdee04ed633ad3041a587be6209cd21`
  - `a_bench` (`--features bench`): `sha256=7bc767cf610ddfc5b8617bb71440830edd667d5223bfd5f883cee8479fb9c28b`
  - `b_release` (`--no-default-features`): `sha256=2f478f247935b8bd201a4a36e89e970c63194cd7acded64a7848cfc95dbc43b1`
  - `b_bench` (`--features bench`): `sha256=4d9509a6e50e3c7caa5c7eda794814f27244e50302ff4caca5aa2e66ccaecad7`
- **Runner**: `run_step3_z3.py` (28 planned / 28 completed runs, 45 rotation events in `rotation_events.csv`)
- **Verified archive (retained locally off-repo)**: `step3-v8-throughput-z3-results.tar.gz`, `sha256sum = ee56d38196009391709a7d6cc04eee584ed2efde4f77b95e72c28c6d8de585fc` (`complete: true`, `failed: false`, `runs_started: 28`, 28/28 `result.json` + `run-metadata.json` verified)
- **Cloud cleanup verification**: `terraform destroy` destroyed all 5 temporary resources; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: Pure WAL (`1 GiB` single segment, `2 GiB` target SST, `warmup=0s`, `measure=2s`, `1 KiB`)

| Run ID | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%` | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pure_wal_c512_1k_a_t8_r1` | 254,336 | 1.95 | 3.73 | 4.37 | 5.25 | 34.76 | 87.88 | 683.71 | 689 | 606.4 | 1.206 |
| `pure_wal_c512_1k_b_t8_r1` | 202,090 | 2.18 | 6.83 | 8.34 | 10.71 | 38.91 | 86.00 | 591.42 | 646 | 608.3 | 1.962 |
| `pure_wal_c512_1k_b_t12_r1` | 206,788 | 2.12 | 7.36 | 9.19 | 11.83 | 43.49 | 89.08 | 700.79 | 643 | 611.3 | 1.626 |
| `pure_wal_c1024_1k_a_t8_r1` | 222,296 | 4.59 | 7.48 | 8.95 | 11.61 | 38.44 | 88.49 | 659.33 | 658 | 570.7 | 1.413 |
| `pure_wal_c1024_1k_b_t8_r1` | 191,448 | 5.10 | 10.83 | 13.22 | 18.94 | 40.27 | 85.99 | 585.12 | 652 | 585.6 | 1.909 |
| `pure_wal_c1024_1k_b_t8_w1024_r1` | 194,764 | 5.02 | 10.94 | 12.96 | 15.71 | 39.64 | 85.92 | 583.35 | 654 | 583.5 | 1.906 |
| `pure_wal_c1024_1k_b_t12_w1024_r1` | 202,910 | 4.28 | 13.62 | 15.77 | 19.20 | 45.46 | 88.44 | 726.81 | 664 | 598.8 | 1.778 |
| `pure_wal_c2048_1k_a_t8_r1` | 196,178 | 10.31 | 13.39 | 15.38 | 16.78 | 41.72 | 89.07 | 629.75 | 812 | 538.9 | 1.504 |
| `pure_wal_c2048_1k_b_t8_r1` | 192,152 | 10.41 | 21.85 | 25.86 | 27.98 | 39.80 | 85.99 | 580.10 | 719 | 585.4 | 1.651 |
| `pure_wal_c2048_1k_b_t8_w1024_r1` | 189,342 | 10.49 | 18.68 | 21.66 | 25.27 | 40.95 | 85.34 | 581.21 | 713 | 577.2 | 1.284 |
| `pure_wal_diag_c512_1k_a_t8_r1` | 230,767 | 2.16 | 3.82 | 4.53 | 5.36 | 38.97 | 90.37 | 701.76 | 645 | 566.8 | 0.779 |
| `pure_wal_diag_c512_1k_b_t8_r1` | 199,391 | 2.21 | 6.98 | 8.52 | 9.87 | 41.78 | 89.70 | 633.50 | 548 | 567.5 | 1.104 |

### Pure WAL Diagnostic Breakdown (`--features bench`, `C512 / 1 KiB`, `2.0s`)

| Counter | Arm A (`bb4a74f9`, `P=4`) | Arm B (`b4ef08bf`, `P=16`) | Change |
| --- | ---: | ---: | ---: |
| `worker_deferred_placement_cpu_ns` | 548,776,439 ns (548.8 ms) | 342,802,827 ns (342.8 ms) | −37.5% |
| `worker_packed_encode_cpu_ns` | 183,429,569 ns (183.4 ms) | 162,563,987 ns (162.6 ms) | −11.4% |
| `worker_deferred_stamp_cpu_ns` | 2,826,186 ns (2.8 ms) | 21,032,492 ns (21.0 ms) | +644.2% (7.4×) |
| `worker_deferred_allocator_busy_retries` | 2,394 | 790 | −67.0% |
| `worker_deferred_extent_pending_stalls` | 6,352 | 8,583 | +35.1% |
| `worker_packed_data_frames` | 156,104 | 132,743 | −15.0% |
| `worker_packed_tickets` | 456,836 (2.93/page) | 380,348 (2.87/page) | −16.7% |
| `worker_solo_deferred_data_frames` | 5,501 (1.19%) | 19,131 (4.79%) | +247.8% (3.48×) |
| `worker_data_sqes_submitted` | 23,831 | 52,624 | +120.8% (2.21×) |
| `cqe_count` | 41,126 | 78,995 | +92.1% (1.92×) |
| `commit_groups` (`fdatasync` / `frontier`) | 8,647 (53.47 bufs/grp) | 13,185 (30.30 bufs/grp) | +52.5% |
| `native_preparation_wait_ns` | 296.94 s | 0.085 s | −99.97% |
| Event-sampled avg in-flight tickets | 163.12 | 80.45 | −50.7% |

> Diagnostic runs (`--features bench`) are reported strictly for internal attribution, not as unprofiled throughput scores.

## Suite 2: V8 PITR `hard_link` Formal (`10s`, `512 MiB` segment, `warmup=2s`)

### Cell Means

| Cell | Arm | n | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%` | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_512m` | `a_t8` (`P=4`) | 3 | 217,905 | 2.12 | 5.21 | 42.13 | 55.15 | 42.50 | 27.27 | 678.40 | 1,466 | 793.8 | 3.318 |
| `c512_1k_512m` | `b_t8` (`P=16`) | 3 | 199,808 | 2.11 | 7.88 | 44.33 | 59.03 | 43.80 | 31.30 | 624.95 | 1,329 | 816.3 | 3.790 |
| `c512_1k_512m` | `b_t12` (`P=16`) | 3 | 191,152 | 2.00 | 15.12 | 42.68 | 62.15 | 49.57 | 28.69 | 697.61 | 1,322 | 786.4 | 3.566 |
| `c512_256b_512m` | `b_t8` (`P=16`) | 2 | 230,166 | 1.84 | 5.94 | 9.19 | 97.26 | 36.39 | 30.34 | 631.92 | 958 | 434.7 | 2.049 |
| `c512_256b_512m` | `b_t12` (`P=16`) | 2 | 237,544 | 1.78 | 6.02 | 19.66 | 110.20 | 42.18 | 29.46 | 805.23 | 1,003 | 421.4 | 1.984 |

### Per-Run Formal Results

| Run ID | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%` | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pitr_formal_c512_1k_512m_a_t8_r1` | 216,954.8 | 2.12 | 5.34 | 42.58 | 53.72 | 42.50 | 27.40 | 675.14 | 1,471.07 | 788.54 | 3.363 |
| `pitr_formal_c512_1k_512m_b_t8_r1` | 198,535.1 | 2.12 | 7.90 | 46.86 | 62.45 | 44.07 | 30.86 | 626.25 | 1,310.31 | 811.53 | 3.806 |
| `pitr_formal_c512_1k_512m_b_t12_r1` | 191,787.1 | 2.01 | 14.17 | 42.22 | 62.59 | 49.83 | 29.13 | 706.51 | 1,250.33 | 789.84 | 3.561 |
| `pitr_formal_c512_1k_512m_b_t8_r2` | 200,790.1 | 2.11 | 7.71 | 44.40 | 55.95 | 43.54 | 31.13 | 626.24 | 1,348.07 | 815.86 | 3.754 |
| `pitr_formal_c512_1k_512m_b_t12_r2` | 191,756.2 | 2.00 | 14.57 | 42.53 | 62.05 | 49.58 | 29.00 | 700.03 | 1,337.27 | 787.68 | 3.553 |
| `pitr_formal_c512_1k_512m_a_t8_r2` | 218,239.6 | 2.11 | 5.20 | 42.90 | 56.18 | 42.38 | 26.74 | 676.04 | 1,442.27 | 798.66 | 3.181 |
| `pitr_formal_c512_1k_512m_b_t12_r3` | 189,912.1 | 1.99 | 16.62 | 43.28 | 61.79 | 49.29 | 27.93 | 686.29 | 1,377.39 | 781.55 | 3.583 |
| `pitr_formal_c512_1k_512m_a_t8_r3` | 218,521.5 | 2.12 | 5.09 | 40.90 | 55.55 | 42.62 | 27.67 | 684.01 | 1,485.79 | 794.11 | 3.409 |
| `pitr_formal_c512_1k_512m_b_t8_r3` | 200,099.0 | 2.11 | 8.05 | 41.74 | 58.69 | 43.79 | 31.92 | 622.36 | 1,328.20 | 821.61 | 3.810 |
| `pitr_formal_c512_256b_512m_b_t8_r1` | 229,654.8 | 1.85 | 5.93 | 9.27 | 95.37 | 36.40 | 30.07 | 632.19 | 974.16 | 435.73 | 2.061 |
| `pitr_formal_c512_256b_512m_b_t12_r1` | 242,360.3 | 1.75 | 5.86 | 20.49 | 109.08 | 41.40 | 29.26 | 807.88 | 1,011.82 | 419.18 | 1.971 |
| `pitr_formal_c512_256b_512m_b_t12_r2` | 232,727.1 | 1.81 | 6.18 | 18.82 | 111.33 | 42.96 | 29.66 | 802.57 | 993.22 | 423.55 | 1.997 |
| `pitr_formal_c512_256b_512m_b_t8_r2` | 230,676.3 | 1.83 | 5.95 | 9.11 | 99.15 | 36.37 | 30.60 | 631.65 | 941.83 | 433.68 | 2.036 |

## Suite 3: V8 PITR `hard_link` Sustained 30s Diagnostic (`--features bench`, `512 MiB` segment)

| Run ID | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `wal%`* | `tok%` | RSS MiB | BW MiB/s | QD | Rotations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pitr_sust30_c512_1k_512m_b_t8_r1` | 190,131 | 2.22 | 7.69 | 50.24 | 62.68 | 11.65 | 657.72 | 1,530 | 798.4 | 3.742 | 18 |
| `pitr_sust30_c512_1k_512m_b_t12_r1` | 184,194 | 2.20 | 11.52 | 45.89 | 58.14 | 9.39 | 743.43 | 1,539 | 779.5 | 3.596 | 17 |
| `pitr_sust30_c512_256b_512m_b_t12_r1` | 205,809 | 2.04 | 7.25 | 10.74 | 80.91 | 16.00 | 775.15 | 1,514 | 405.4 | 2.009 | 10 |

\*`wal_io_worker_cpu_pct` in 30s sustained runs is understated because `wal-io-worker` respawns on each 512 MiB segment rotation; the sampled TID reflects only the surviving segment's active portion of the `[5s, 28s]` window. Similarly, `wal_io_start`/`wal_io_end` deltas in `runs.csv` can be negative across segment rotations (e.g., `pitr_sust30_c512_1k_512m_b_t8_r1` rotated near the boundary and is cleared to empty in `runs.csv`).

## Next Steps

1. **Revert `DEFAULT_V8_NATIVE_PREP_PERMITS` to `4`** (or run a fast `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=2/4/8/16` sweep on `b4ef08bf`) to unlock Step 2's **−37.5%** placement CPU, **−67%** busy-retry, **−11.4%** packed encode, **−92%** Tokio CPU, and **−137 MiB** RSS wins without the `P=16` coalescing collapse.
2. **Replace accidental `P=4` backpressure with an explicit worker-side coalescing window** so high `P` achieves both zero `native_preparation_wait` and large `PackedData` / `fdatasync` waves.
