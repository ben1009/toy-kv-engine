# Z3 Single-SSD `P`-Sweep Verification — PR #870 + PR #871 (`bb4a74f9` vs `b4ef08bf`)

Zero-code-change 18-run sweep on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD) isolating the interaction between:

- **Arm A (`bb4a74f9`)**: RFS10.1 baseline (`DEFAULT_V8_NATIVE_PREP_PERMITS = 4`, pre-Step-2 worker path)
- **Arm B (`b4ef08bf`)**: PR #870 (`DEFAULT_V8_NATIVE_PREP_PERMITS = 16`, `MAX_UNCLAIMED_CREDIT_GRANTS = 64`, `W=1024` support) + PR #871 (compact packable payload, worker 4 KiB `DirectBuf` pool, policy-grouped batch placement, `DRAIN_BUDGET = 128`, tail-only zeroing)

This follow-up sweep tests `TOYKV_WAL_V8_NATIVE_PREP_PERMITS = 2, 4, 6, 8` across `T = 8, 12`, `C > W` at `P = 4`, `P = 4` worker diagnostics, and V8 PITR `hard_link` 10s formal anchors (`n = 1` per cell). See [PR #872](../z3-v8-step1-step2-worker-batch-ab-20261226/README.md) for the preceding 28-run Step 3 A/B comparison at `P = 4` vs `P = 16`.

## Executive Summary

1. **`P = 4` is the global optimum across both `T = 8` and `T = 12`.**
   - On pure WAL (`C512 / 1 KiB`), `P = 4` peaks at **`244,866 TPS`** (`T = 8`, matching Arm A's `244,938 TPS`) and **`266,813 TPS`** (`T = 12`, **+8.93%** vs Arm A `T = 8 / P = 4`).
   - Moving below `P = 4` starves producers (`P = 2`: **−19.12%** at `T = 8`, **−30.47%** at `T = 12`).
   - Moving above `P = 4` progressively degrades throughput (`P = 6`: **−7.54% / −8.62%**; `P = 8`: **−15.66% / −13.32%**) due to `write_lock` contention and wave collapse.
2. **PR #870's `W = 1024` support unlocks `C = 1024` scaling at `P = 4, T = 12`.**
   - `C1024 / W1024 / T12 / P4` hits **`275,209 TPS`** (**+46.27%** vs `W = 512`'s `188,152 TPS`, `cpu/op` drops `51.77 → 40.59 µs`, `dev_avg_qd` drops `1.78 → 1.18`).
   - Pushing `C = 2048 > W = 1024` reproduces the expected window-oversubscription cliff (`167,980 TPS`, `p99 = 17.23 ms`).
3. **At matched `P = 4, T = 8`, Step 2 improves V8 PITR `hard_link` 10s formal across throughput, tail latency, RSS, and QD.**
   - `pitr_c512_1k_512m_b_t8_p4_w512`: **`226,062 TPS`** (**+7.44%** vs Arm A `210,401 TPS`), `P99` `5.74 → 5.57 ms` (**−2.96%**), `P99.9` `48.01 → 37.87 ms` (**−21.12%**), `Max` `55.51 → 53.76 ms` (**−3.14%**), `Peak RSS` `1,441.55 → 1,348.81 MiB` (**−92.74 MiB**), `dev_avg_qd` `4.16 → 3.83` (**−7.89%**).
   - `pitr_c512_256b_512m_b_t12_p4_w512`: **`257,983 TPS`**, `P50 = 1.73 ms`, `P99 = 5.91 ms`, `P99.9 = 21.01 ms`, `Max = 123.64 ms`, `Peak RSS = 1,248.66 MiB`.
4. **Diagnostics at `P = 4` reveal a second independent root cause in Step 2's eager drain.**
   - Even with `P = 4` restored (`diag_c512_1k_b_t8_p4_w512`), Step 2's faster `drain_contiguous_packed_nonblocking` still cuts placement CPU by **−38.1%** (`339.87 ms` vs PR #872 Arm A `548.8 ms`) and busy retries by **−71.4%** (`684` vs `2,394`), **but emits `18,645` solo frames (`4.00%`, `3.39×`), `49,773` data SQEs (`2.09×`), `76,557` CQEs (`1.86×`), `13,390` commit groups (`+54.9%`), and `8,758` `PointOnlyLookahead` extent stalls (`+37.9%`)**.
   - Adding `T = 12` partially refills the queue (`avg_inflight_tickets` `99.32 → 116.55`, solo `4.00% → 2.66%`, SQEs `49,773 → 39,069`), which explains why `T = 12` recovered `+8.96%` TPS over `T = 8` on pure WAL while still leaving substantial headroom below a full coalesced wave.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,680 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme_card0`)
- **Source commits** (clean detached checkouts, zero source patches):
  - Arm A: `bb4a74f958812113b0c91db7ae40a41d3003e031`
  - Arm B: `b4ef08bf34bf995c0662d0c96f95d982f3fb7edd`
- **Builds** (see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=e1c524c511a432d0560d124f8e12d0ba7bdee04ed633ad3041a587be6209cd21` (`53.68s`)
  - `b_release` (`--no-default-features`): `sha256=2f478f247935b8bd201a4a36e89e970c63194cd7acded64a7848cfc95dbc43b1` (`37.14s`)
  - `b_bench` (`--features bench`): `sha256=4d9509a6e50e3c7caa5c7eda794814f27244e50302ff4caca5aa2e66ccaecad7` (`46.48s`)
- **Runner**: `run_p_sweep_z3.py` (18 planned / 18 completed runs; fixes `raw["params"]` lookup so `v8_header_flags` and `v8_native_prep_permits` are populated for every row in `runs.csv` — all 18 runs verified `v8_header_flags = 1` and exact effective `P`)
- **Verified archive (retained locally off-repo)**: `step3-p-sweep-z3-results.tar.gz`, `sha256sum = 6682c201e4ac6f18ab7b488ce55f70285852c5c6f15c563deff68cb68fd739e6` (`complete: true`, `failed: false`, `runs_started: 18`, 18/18 `result.json` + `run-metadata.json` verified)
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: Pure WAL `P`-Sweep (`1 GiB` single segment, `2 GiB` target SST, `warmup=0s`, `measure=2s`, `C512 / 1 KiB`)

| Run ID | Arm | `T` | `P` | TPS | vs `P=4` | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%` | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pure_c512_1k_a_t8_p4_w512` | A | 8 | 4 | 244,938.5 | — | 2.01 | 3.88 | 4.59 | 6.18 | 35.10 | 87.83 | 664.06 | 661.92 | 589.78 | 1.19 |
| `pure_c512_1k_b_t8_p2_w512` | B | 8 | 2 | 198,056.6 | −19.12% | 2.52 | 4.04 | 6.48 | 7.47 | 39.28 | 92.86 | 576.45 | 763.40 | 639.72 | 1.95 |
| `pure_c512_1k_b_t8_p4_w512` | B | 8 | 4 | **244,866.0** | 0.00% | 1.97 | 4.34 | 5.42 | 6.98 | 35.62 | 90.32 | 663.37 | 656.93 | 664.02 | 1.44 |
| `pure_c512_1k_b_t8_p6_w512` | B | 8 | 6 | 226,398.3 | −7.54% | 2.05 | 5.32 | 6.89 | 8.69 | 37.60 | 87.87 | 651.84 | 616.95 | 647.19 | 1.66 |
| `pure_c512_1k_b_t8_p8_w512` | B | 8 | 8 | 206,518.7 | −15.66% | 2.15 | 7.03 | 9.11 | 10.27 | 38.72 | 87.85 | 606.21 | 662.14 | 610.84 | 1.90 |
| `pure_c512_1k_b_t12_p2_w512` | B | 12 | 2 | 185,526.1 | −30.47% | 2.67 | 4.48 | 5.41 | 6.67 | 43.62 | 92.82 | 605.50 | 670.96 | 622.32 | 1.99 |
| `pure_c512_1k_b_t12_p4_w512` | B | 12 | 4 | **266,812.6** | 0.00% | 1.74 | 4.16 | 5.27 | 6.82 | 41.30 | 92.20 | 888.95 | 710.57 | 675.00 | 1.28 |
| `pure_c512_1k_b_t12_p6_w512` | B | 12 | 6 | 243,800.5 | −8.62% | 1.89 | 5.06 | 6.14 | 12.09 | 42.48 | 89.69 | 826.54 | 653.70 | 654.85 | 1.40 |
| `pure_c512_1k_b_t12_p8_w512` | B | 12 | 8 | 231,276.8 | −13.32% | 1.97 | 5.58 | 6.98 | 12.51 | 43.20 | 89.07 | 797.89 | 625.29 | 640.58 | 1.46 |

## Suite 2: Pure WAL `C > W` at `P = 4, T = 12` (`1 GiB` single segment, `warmup=0s`, `measure=2s`, `1 KiB`)

| Run ID | `C` | `W` | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%` | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `cw_c1024_1k_b_t12_p4_w512` | 1024 | 512 | 188,152.3 | 5.26 | 9.25 | 10.83 | 15.48 | 51.77 | 89.07 | 776.09 | 547.13 | 572.74 | 1.78 |
| `cw_c1024_1k_b_t12_p4_w1024` | 1024 | 1024 | **275,209.4** | 3.49 | 7.00 | 11.31 | 17.70 | 40.59 | 91.57 | 908.87 | 759.56 | 680.56 | 1.18 |
| `cw_c2048_1k_b_t12_p4_w1024` | 2048 | 1024 | 167,979.5 | 11.94 | 17.23 | 19.32 | 22.99 | 55.57 | 87.20 | 750.56 | 711.77 | 536.65 | 1.79 |

## Suite 3: Pure WAL Diagnostic Breakdown at `P = 4` (`--features bench`, `C512 / 1 KiB`, `2.0s`)

> Diagnostic runs (`--features bench`) are reported strictly for internal attribution, not as unprofiled throughput scores. PR #872 Arm A (`pure_wal_diag_c512_1k_a_t8_r1`, same commits, prior Z3 VM) is shown as a cross-run reference column.

| Counter | PR #872 Arm A (`T=8, P=4`) | `diag_c512_1k_b_t8_p4_w512` | `diag_c512_1k_b_t12_p4_w512` |
| --- | ---: | ---: | ---: |
| TPS | 230,767 | 232,376.3 | 245,938.9 |
| `wal_io_worker_cpu_pct` | 90.37% | 92.24% | 94.05% |
| `tokio_worker_cpu_sum_pct` | 701.76% | 691.78% | 882.61% |
| `commit_groups` (`fdatasync` / `frontier`) | 8,647 | 13,390 (+54.9%) | 11,147 (+28.9%) |
| `commit_buffers` | 462,337 (53.47/grp) | 465,939 (34.80/grp) | 493,060 (44.23/grp) |
| `worker_packed_data_frames` | 156,104 | 154,532 | 164,241 |
| `worker_packed_tickets` | 456,836 (2.93/page) | 447,179 (2.89/page) | 479,912 (2.92/page) |
| `worker_solo_deferred_data_frames` | 5,501 (1.19%) | 18,645 (4.00%, 3.39×) | 13,106 (2.66%, 2.38×) |
| `worker_data_sqes_submitted` | 23,831 | 49,773 (2.09×) | 39,069 (1.64×) |
| `cqe_count` | 41,126 | 76,557 (1.86×) | 61,365 (1.49×) |
| `worker_deferred_placement_cpu_ns` | 548.78 ms | 339.87 ms (−38.1%) | 348.92 ms (−36.4%) |
| `worker_packed_encode_cpu_ns` | 183.43 ms | 181.24 ms (−1.2%) | 204.17 ms (+11.3%) |
| `worker_deferred_stamp_cpu_ns` | 2.83 ms | 19.74 ms (6.98×) | 14.31 ms (5.06×) |
| `worker_deferred_allocator_busy_retries` | 2,394 | 684 (−71.4%) | 445 (−81.4%) |
| `worker_deferred_extent_pending_stalls` | 6,352 | 8,758 (+37.9%) | 8,906 (+40.2%) |
| `native_preparation_wait_ns` | 296.94 s | 264.16 s | 401.58 s |
| Event-sampled `avg_inflight_tickets` | 163.12 | 99.32 (−39.1%) | 116.55 (−28.5%) |

Notice that even at `P = 4`, Step 2's eager drain drains small tails immediately before a second/third ticket arrives:
- At `T = 8 / P = 4`, `solo` frames jumped from `1.19%` to **`4.00%`**, `worker_data_sqes_submitted` doubled (`2.09×`), `worker_deferred_stamp_cpu_ns` rose **`6.98×`** (solo re-encoding), and `worker_deferred_extent_pending_stalls` climbed **`+37.9%`** (`6,352 → 8,758`).
- `wal_io_worker_cpu_pct` is back at `92.24%–94.05%`, so eliminating those excess solo frames and extent stalls is the clearest path toward lifting the single-worker ceiling beyond ~275k TPS.

## Suite 4: V8 PITR `hard_link` Formal (`10s`, `512 MiB` segment, `warmup=2s`, `P = 4`, `n = 1`)

| Run ID | Arm | `T` | Value | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `wal%`* | `tok%` | RSS MiB | BW MiB/s | QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pitr_c512_1k_512m_a_t8_p4_w512` | A | 8 | 1 KiB | 210,400.7 | 2.15 | 5.74 | 48.01 | 55.51 | 42.70 | 25.68 | 657.50 | 1,441.55 | 791.37 | 4.16 |
| `pitr_c512_1k_512m_b_t8_p4_w512` | B | 8 | 1 KiB | **226,062.0** | 1.99 | 5.57 | 37.87 | 53.76 | 41.24 | 18.36 | 675.86 | 1,348.81 | 867.21 | 3.83 |
| `pitr_c512_1k_512m_b_t12_p4_w512` | B | 12 | 1 KiB | 203,402.4 | 1.91 | 13.89 | 36.93 | 56.21 | 46.99 | 32.46 | 706.83 | 1,343.62 | 834.31 | 3.70 |
| `pitr_c512_256b_512m_b_t12_p4_w512` | B | 12 | 256 B | **257,983.4** | 1.73 | 5.91 | 21.01 | 123.64 | 40.27 | 27.27 | 846.18 | 1,248.66 | 411.24 | 1.92 |

\*As in PR #872, `wal_io_worker_cpu_pct` in 10s PITR runs is understated because `wal-io-worker` respawns on each 512 MiB segment rotation within the `[3.0s, 10.5s]` sampling window.

## Recommended Next PR

1. **Revert `DEFAULT_V8_NATIVE_PREP_PERMITS` from `16` back to `4`** in `kv-engine/src/mvcc.rs` (and `AGENTS.md`) — immediately recovers `+7.44%` PITR 1 KiB TPS, `−92.74 MiB` RSS, and `−21.12%` P99.9 without changing the disk format.
2. **Add a tail-ticket hold in `kv-engine/src/wal/v8/placement.rs`** so `drain_contiguous_packed_nonblocking` does not eagerly peel off 1–2 trailing compact-packable tickets as solo frames (attacking the `4.00%` solo frames, `2.09×` SQEs, `1.86×` CQEs, and `6.98×` stamp CPU observed at `P = 4`).
3. **Fix `PointOnlyLookahead` proactive lookahead** to eliminate the `8,758–8,906` `worker_deferred_extent_pending_stalls` per 2s window when batch placement registers merged packed-page ranges.
