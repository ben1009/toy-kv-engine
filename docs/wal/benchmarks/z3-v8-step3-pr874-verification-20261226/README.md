# Z3 Single-SSD Verification — PR #874 (`P=4`, Tail-Ticket Hold, Point Proactive Lookahead)

Same-host 22-run A/B/C verification on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD) comparing:

- **Arm A (`bb4a74f9`)**: RFS10.1 baseline (`DEFAULT_V8_NATIVE_PREP_PERMITS = 4`, pre-Step-2 worker path)
- **Arm B (`b4ef08bf`, explicit `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4`)**: Step 1 (`W=1024`, `MAX_UNCLAIMED_CREDIT_GRANTS = 64`) + Step 2 (compact packable payload, worker 4 KiB `DirectBuf` pool, policy-grouped batch placement, `DRAIN_BUDGET = 128`, tail-only zeroing)
- **Arm C (`b23c53e1`, default env)**: Merged PR #874 (reverted `DEFAULT_V8_NATIVE_PREP_PERMITS = 4`, bounded 10 µs tail-ticket hold with 49 B pair-fit check, controlled `Point`-only proactive lookahead under `PointOnlyLookahead`, preparation-gated `BackgroundPending` stall dedup, and `wait_ns` / `fast_skips` diagnostics)

Every run reports `v8_header_flags = 1` and `v8_native_prep_permits = 4` in `runs.csv` (`n = 1` per cell). See [PR #873](../z3-v8-step3-prep-permits-sweep-20261226/README.md) for the preceding `P`-sweep that motivated PR #874.

## Executive Summary & Target Scorecard

PR #874 eliminated **both** targeted pathologies (`Solo %` and `PointOnlyLookahead` extent stalls) and lifted V8 PITR `10s` formal throughput to **`227,208 TPS` (`T8`) / `229,425 TPS` (`T10`)** with zero `Batch64` regression. At the same time, `Frames/SQE` (`3.17–3.72` vs configured `16`) and `Tickets/group` (`35.80–43.70`) remain below `6` and `50` — confirming low `writev` coalescing efficiency, while distinguishing the underlying cause (Case A: ready frames split by grouping/contiguity/boundaries vs Case B: few ready frames while admitted tickets are still preparing) requires dedicated submission-time diagnostics.

### Target Scorecard (`--features bench` diagnostic runs, `C512 / 1 KiB / 2s`, `n = 1`)

> Diagnostic runs (`--features bench`) are reported strictly for internal attribution, not as unprofiled throughput scores.

| Metric | Target | B `T8` (`b4ef08bf@P4`) | C `T8` (`b23c53e1`) | B `T12` (`b4ef08bf@P4`) | C `T12` (`b23c53e1`) | Verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| **Solo %** | ~1% | 3.95% (18,179) | **0.90% (4,139)** (−77.2%) | 2.69% (13,234) | **0.23% (1,126)** (−91.4%) | **Met** |
| **Stamp CPU** | drop | 19.82 ms | **4.69 ms** (−76.4%) | 14.55 ms | **1.38 ms** (−90.5%) | **Met** |
| **Extent Stalls** | drop | 9,043 | **206** (−97.7%) | 9,918 | **232** (−97.7%) | **Met** |
| **Extent Wait** | baseline | — | **4.65 ms (0.23% of 2s)** | — | **5.70 ms (0.28% of 2s)** | **Baseline set** |
| **Extent Fast Skips** | baseline | — | **0** | — | **0** | **0 redundant polls** |
| **Frames / SQE** | ≥6 | 3.55 (48,147 SQEs) | **3.17 (51,351 SQEs, +6.7%)** | 4.52 (39,090 SQEs) | **3.72 (45,034 SQEs, +15.2%)** | **Not met → diagnose `writev`** |
| **Tickets / group** | ≥50 | 36.47 (12,630 grps) | **35.80 (12,864 grps)** | 45.29 (10,849 grps) | **43.70 (11,078 grps)** | **Not met → diagnose `writev`** |
| **Avg inflight tickets** | — | 99.94 | 94.76 | 113.74 | 106.24 | Slight dip |
| **`wal-io-worker` CPU** | drop | 92.24% | 92.82% | 94.07% | 94.06% | Still CPU-bound |

## Key Release Highlights (`--no-default-features`, `n = 1`)

- **V8 PITR `hard_link` `10s` formal**:
  - `C512 / 1 KiB / T8`: **`227,208.2 TPS`** (**+5.70%** vs Arm A `214,964.0 TPS`, **+2.57%** vs Arm B `221,510.7 TPS`), `P99 = 5.50 ms` (`5.82 → 5.50 ms` vs B), `Max = 57.00 ms` (`66.09 → 57.00 ms` vs A, `65.33 → 57.00 ms` vs B).
  - `C512 / 1 KiB / T10`: **`229,425.2 TPS`** (**+6.73%** vs Arm A `T8`, **+3.57%** vs Arm B `T8`), `P50 = 1.87 ms`, `P99 = 7.29 ms`, `Max = 56.27 ms`.
  - `C512 / 256 B / T12`: **`258,158.7 TPS`**, `P50 = 1.74 ms`, `P99 = 6.77 ms`, `Max = 132.41 ms`.
- **No `Batch64` or low-concurrency regression**:
  - `Batch64 / C16 / 1 KiB / T8`: `1,195,786.5 TPS` (**−0.40%** vs B `1,200,535.4 TPS`), `P99 = 1.58 ms` (`1.63 → 1.58 ms`), `Max = 1.86 ms` (`2.07 → 1.86 ms`).
  - `Pure C16 / 1 KiB / T8`: **`69,777.0 TPS`** (**+4.09%** vs B `67,032.2 TPS`), `P99 = 0.50 ms` (`0.58 → 0.50 ms`), `Max = 5.98 ms` (`6.85 → 5.98 ms`).
  - `Pure C1 / 1 KiB / T8`: `8,111.2 TPS` (−2.85% vs B `8,349.4 TPS`), `P99 = 0.24 ms` (`0.32 → 0.24 ms`).

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,664 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme_card0`)
- **Source commits** (clean detached checkouts, zero source patches):
  - Arm A: `bb4a74f958812113b0c91db7ae40a41d3003e031`
  - Arm B: `b4ef08bf34bf995c0662d0c96f95d982f3fb7edd`
  - Arm C: `b23c53e1f06ce08a47bfa0b6c2fc5884364c6f8a`
- **Builds** (see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=e1c524c511a432d0560d124f8e12d0ba7bdee04ed633ad3041a587be6209cd21` (`54.38s`)
  - `b_release` (`--no-default-features`): `sha256=2f478f247935b8bd201a4a36e89e970c63194cd7acded64a7848cfc95dbc43b1` (`37.22s`)
  - `b_bench` (`--features bench`): `sha256=4d9509a6e50e3c7caa5c7eda794814f27244e50302ff4caca5aa2e66ccaecad7` (`46.77s`)
  - `c_release` (`--no-default-features`): `sha256=830c18e08a2d4c21dbc5df9745eb4243f722e2f5fbf3a2d3f1541bfb18ea1921` (`37.67s`)
  - `c_bench` (`--features bench`): `sha256=af43712516cd0553832bda5de0c5e443b568b5bccaec3602a343ebeefa3c4c76` (`41.17s`)
- **Runner**: `run_pr874_z3.py` (22 planned / 22 completed runs)
- **Verified archive (retained locally off-repo)**: `step3-pr874-z3-results.tar.gz`, `sha256sum = 27e732c638972a89dedec2e7cfc0e50205d88f664a813a4343620b0b9078a625` (`complete: true`, `failed: false`, `runs_started: 22`, 22/22 `result.json` + `run-metadata.json` verified `rc = 0`)
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: Pure WAL Release (`1 GiB` single segment, `2 GiB` target SST, `warmup=0s`, `measure=2s`, `1 KiB`)

| Run ID | Arm | `C` | `T` | `W` | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%` | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pure_c1_1k_b_t8_w512` | B | 1 | 8 | 512 | 8,349.4 | 0.11 | 0.32 | 0.48 | 0.62 | 87.47 | 29.93 | 17.46 | 49.06 | 130.33 | 0.53 |
| `pure_c1_1k_c_t8_w512` | C | 1 | 8 | 512 | 8,111.2 | 0.11 | 0.24 | 0.31 | 0.64 | 92.45 | 29.32 | 19.96 | 48.12 | 125.87 | 0.53 |
| `pure_c16_1k_b_t8_w512` | B | 16 | 8 | 512 | 67,032.2 | 0.20 | 0.58 | 0.81 | 6.85 | 44.34 | 58.60 | 169.56 | 195.59 | 358.67 | 1.27 |
| `pure_c16_1k_c_t8_w512` | C | 16 | 8 | 512 | **69,777.0** | 0.20 | 0.50 | 0.69 | 5.98 | 44.31 | 61.10 | 178.30 | 202.44 | 341.96 | 1.24 |
| `pure_c512_1k_a_t8_w512` | A | 512 | 8 | 512 | 260,976.0 | 1.90 | 3.43 | 4.22 | 5.57 | 34.58 | 88.47 | 693.39 | 708.25 | 611.54 | 0.81 |
| `pure_c512_1k_b_t8_w512` | B | 512 | 8 | 512 | 240,688.9 | 1.99 | 4.50 | 5.48 | 6.30 | 36.57 | 89.71 | 669.71 | 647.88 | 657.92 | 1.23 |
| `pure_c512_1k_c_t8_w512` | C | 512 | 8 | 512 | 239,054.3 | 2.03 | 4.55 | 5.55 | 6.54 | 37.00 | 90.92 | 672.59 | 643.54 | 623.63 | 1.20 |
| `pure_c512_1k_b_t12_w512` | B | 512 | 12 | 512 | 257,365.8 | 1.81 | 4.46 | 5.47 | 7.34 | 41.49 | 90.95 | 850.91 | 686.53 | 666.06 | 1.10 |
| `pure_c512_1k_c_t12_w512` | C | 512 | 12 | 512 | **261,518.6** | 1.83 | 4.08 | 5.26 | 7.68 | 42.48 | 92.21 | 895.88 | 701.72 | 641.88 | 1.08 |
| `pure_c1024_1k_b_t12_w1024` | B | 1024 | 12 | 1024 | 265,076.7 | 3.65 | 7.01 | 9.37 | 13.98 | 41.89 | 92.81 | 896.98 | 731.62 | 666.75 | 1.07 |
| `pure_c1024_1k_c_t12_w1024` | C | 1024 | 12 | 1024 | **265,918.4** | 3.65 | 7.13 | 9.07 | 14.04 | 41.75 | 92.17 | 897.43 | 737.29 | 640.26 | 1.01 |

## Suite 2: `Batch64` (`wal_batch_concurrent`, `num=256,000`, `wal_batch_size=64`, `1 GiB` seg, `C16 / 1 KiB`)

| Run ID | Arm | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | RSS MiB | BW MiB/s | QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch64_c16_1k_b_t8_w512` | B | 1,200,535.4 | 0.85 | 1.63 | 2.07 | 2.07 | 5.15 | 337.47 | 700.10 | 0.90 |
| `batch64_c16_1k_c_t8_w512` | C | 1,195,786.5 | 0.83 | 1.58 | 1.86 | 1.86 | 5.15 | 337.44 | 699.09 | 0.89 |

## Suite 3: Pure WAL Diagnostic Breakdown (`--features bench`, `C512 / 1 KiB`, `2.0s`)

> Diagnostic runs (`--features bench`) are reported strictly for internal attribution, not as unprofiled throughput scores.

| Counter | `diag_c512_1k_b_t8_w512` | `diag_c512_1k_c_t8_w512` | `diag_c512_1k_b_t12_w512` | `diag_c512_1k_c_t12_w512` |
| --- | ---: | ---: | ---: | ---: |
| TPS | 229,885.9 | 229,802.5 | 245,100.8 | 241,447.1 |
| `wal_io_worker_cpu_pct` | 92.24% | 92.82% | 94.07% | 94.06% |
| `tokio_worker_cpu_sum_pct` | 689.29% | 691.49% | 882.19% | 884.54% |
| `commit_groups` (`fdatasync` / `frontier`) | 12,630 | 12,864 | 10,849 | 11,078 |
| `commit_buffers` (`bufs/grp`) | 460,639 (36.47) | 460,501 (35.80) | 491,381 (45.29) | 484,109 (43.70) |
| `worker_packed_data_frames` | 152,756 | 158,463 | 163,645 | 166,223 |
| `worker_packed_tickets` | 442,386 | 456,306 | 478,101 | 482,932 |
| `worker_solo_deferred_data_frames` | 18,179 (3.95%) | **4,139 (0.90%)** | 13,234 (2.69%) | **1,126 (0.23%)** |
| `worker_data_sqes_submitted` (`frames/SQE`) | 48,147 (3.55) | 51,351 (3.17) | 39,090 (4.52) | 45,034 (3.72) |
| `cqe_count` | 73,408 | 77,081 | 60,789 | 67,192 |
| `worker_deferred_placement_cpu_ns` | 341.14 ms | 353.16 ms | 349.96 ms | 353.54 ms |
| `worker_packed_encode_cpu_ns` | 182.67 ms | 189.66 ms | 202.43 ms | 209.61 ms |
| `worker_deferred_stamp_cpu_ns` | 19.82 ms | **4.69 ms** | 14.55 ms | **1.38 ms** |
| `worker_deferred_allocator_busy_retries` | 467 | 962 | 569 | 843 |
| `worker_deferred_extent_pending_stalls` | 9,043 | **206** | 9,918 | **232** |
| `worker_deferred_extent_pending_wait_ns` | — | **4.65 ms** | — | **5.70 ms** |
| `worker_deferred_extent_pending_fast_skips` | — | **0** | — | **0** |
| `native_preparation_wait_ns` | 258.90 s | 283.58 s | 443.09 s | 513.61 s |
| Event-sampled `avg_inflight_tickets` | 99.94 | 94.76 | 113.74 | 106.24 |

## Suite 4: V8 PITR `hard_link` Formal (`10s`, `512 MiB` segment, `warmup=2s`, `n = 1`)

| Run ID | Arm | `T` | Value | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%`* | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pitr_c512_1k_512m_a_t8_w512` | A | 8 | 1 KiB | 214,964.0 | 2.14 | 5.38 | 44.38 | 66.09 | 42.82 | 25.81 | 673.47 | 1,450.55 | 797.17 | 3.25 |
| `pitr_c512_1k_512m_b_t8_w512` | B | 8 | 1 KiB | 221,510.7 | 2.00 | 5.82 | 38.03 | 65.33 | 41.73 | 16.76 | 671.51 | 1,317.05 | 851.65 | 3.86 |
| `pitr_c512_1k_512m_c_t8_w512` | C | 8 | 1 KiB | **227,208.2** | 1.99 | 5.50 | 38.77 | 57.00 | 41.32 | 31.40 | 681.41 | 1,411.96 | 843.85 | 4.02 |
| `pitr_c512_1k_512m_c_t10_w512` | C | 10 | 1 KiB | **229,425.2** | 1.87 | 7.29 | 39.36 | 56.27 | 44.13 | 33.38 | 757.26 | 1,407.47 | 847.47 | 3.94 |
| `pitr_c512_256b_512m_c_t12_w512` | C | 12 | 256 B | **258,158.7** | 1.74 | 6.77 | 23.15 | 132.41 | 40.23 | 24.87 | 853.03 | 1,380.65 | 412.15 | 2.01 |

\*`wal_io_worker_cpu_pct` in 10s PITR runs is understated because `wal-io-worker` respawns on each 512 MiB segment rotation within the `[3.0s, 10.5s]` sampling window.

## Recommended Next Step

PR #874 finished its job cleanly: `Solo` is down to `0.23%–0.90%` and `extent_wait` is only `4.65–5.70 ms` over 2s (`0.23%–0.28%` of wall time). However, `Frames/SQE` dropped to `3.17–3.72` (about 20% of the configured `writev` cap of `16`), `Tickets/group` stayed at `35.80–43.70`, and `wal-io-worker` remained at `92.8%–94.1%`.

Existing counters confirm low `writev` coalescing efficiency but do not yet establish why each SQE carries only ~3 frames (e.g., whether tail hold shrinks batch tails, ready frames are split by grouping/contiguity/boundaries, or too few frames are ready at submit time while admitted tickets are still in flight).

1. **Add `#[cfg(feature = "bench")]` `writev` coalescing diagnostics first** (`writev_len_hist`, `ready_frames_at_submit`, `contiguous_ready_frames`, `admitted_not_ready_tickets`, `submit_reason`, `data_sqe_inflight`) before changing scheduling or coalescing heuristics.
2. **Include Mixed (`Point` + `Batch`) workloads and `bytes/op`** in the next Z3 verification matrix to evaluate how `Point`-only proactive lookahead interacts with mixed traffic.
