# Z3 Single-SSD R2 Retirement A/B Report (PR #884)

Same-host 38-run A/B evaluation on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`) comparing:

- **Arm A (`e866f4c5`)**: PR #882 R1 baseline (streams `(op.id, *credits)` directly from `batch_ops` via `ExactSizeIterator`, no `items` repack buffer; still performs repeated `HashMap` lookups per ticket inside `finish_durable_batches`).
- **Arm B (`4a04dce0`)**: PR #884 R2 (single-lookup `finish_durable_batches` with `CachedAnchor { id, charge, dirty }` in `kv-engine/src/wal/v7/admission.rs`, eliminating redundant `owner_reservations` and `state.reservations` `HashMap` lookups per ticket, plus the `v7_rotated_owner_keeps_sealed_quota_after_source_flush` test stabilization).

See [PR #883](../z3-v8-step3-pr882-retire-r1-ab-20261226/README.md) for the preceding R1 A/B report and [PR #881](../z3-v8-worker-cpu-20261226/README.md) for the worker CPU attribution report that motivated the R1/R2/R3 retirement sequence.

## Executive Summary

1. **R2 delivered clear per-ticket retirement CPU and mutex hold-time reductions with zero semantic regressions**:
   - Sampled `retirement` CPU cost fell **`−9.9%`** on `1 KiB` (`620.37 → 558.98 ns/ticket`, `−61.4 ns/ticket`) and **`−11.4%`** on `256 B` (`634.10 → 561.71 ns/ticket`, `−72.4 ns/ticket`).
   - `resource_ledger_retire` average hold dropped **`−32.6%`** on `1 KiB` (`11.62 → 7.83 µs`, `p50` `16,384 → 8,192 ns`, est total `123.49 → 85.04 ms`) and **`−21.1%`** on `256 B` (`8.87 → 7.00 µs`, est total `121.71 → 97.35 ms`).
   - `reservation_owner_retire` average hold dropped **`−28.0%`** on `1 KiB` (`13.79 → 9.92 µs`, est total `146.52 → 107.78 ms`, `contended_est` `1,216 → 963`) and **`−18.2%`** on `256 B` (`11.06 → 9.05 µs`, est total `151.72 → 125.92 ms`, `contended_est` `2,051 → 1,410`).
   - Release throughput (3 interleaved A/B pairs) improved slightly on `t8` cells (`c512_1k_t8` **`+1.05%`** [3/3], `pitr_c512_1k_512m_t8` **`+0.74%`** [2/3, P99 `−1.78%`, Max `−12.24%`]) and stayed within noise at `t12` and `c16` (`c512_1k_t12` `−0.19%` [1/3], `c512_256b_t12` `+0.21%` [2/3], `c16_1k` `−0.64%` [0/3]).
   - In Suite 3 Release `perf`, per-ticket `HashMap<u64, WalV7*>::{insert,remove}` self samples disappeared completely on Arm B (`0.19% → 0.00%` on `1 KiB`, `0.16% → 0.00%` on `256 B`), replaced by single-pass `RawTable::remove` (`0.10%` on `1 KiB`, `0.06%` on `256 B`).
2. **Cumulative R1 + R2 progress (vs PR #881 pre-R1 baseline)**:
   - Sampled `retirement` CPU cost dropped **`−15.2%`** on `1 KiB` (`659.24 → 558.98 ns/ticket`, `−100.3 ns`) and **`−15.3%`** on `256 B` (`663.35 → 561.71 ns/ticket`, `−101.6 ns`).
   - `resource_ledger_retire` average hold dropped **`−35.8%`** on `1 KiB` (`12.20 → 7.83 µs`) and **`−32.8%`** on `256 B` (`10.41 → 7.00 µs`).
   - `reservation_owner_retire` average hold dropped **`−31.3%`** on `1 KiB` (`14.45 → 9.92 µs`) and **`−28.2%`** on `256 B` (`12.60 → 9.05 µs`).
3. **`SmallVec<16>` spill rate remains high (`81.3%–86.6%`), making R3 the clear next target**:
   - `extracted` and `batch_ops` still spilled beyond 16 elements on **`9,403 / 10,861` (`86.6%`)** of `1 KiB` batches and **`11,312 / 13,914` (`81.3%`)** of `256 B` batches in Arm B, with `items_spills = 0`, `owner_switches = 0`, and `pinned_fallback = 0`.
   - Arm B `perf` also still shows `SmallVec::truncate` / `SmallVec::try_grow` samples on those two buffers.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,680 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`; initial bootstrap `/dev/md127` RAID0 was stopped, superblocks zeroed, and `/dev/nvme1n1` reformatted directly before benchmarking). `run_r2_ab_z3.py` rejects `md*`/`dm-*` mount sources and enforces `ext4` + `noatime`.
- **CPU affinity**: `effective_cpus = [0..15]` and `rc = 0` verified on **`38/38`** runs.
- **Source commits** (clean detached checkouts, `source_patch_sha256: null`):
  - Arm A: `e866f4c59d6b9be13538ff835863c93a41475a1d`
  - Arm B: `4a04dce0cbe5c3b07ff541dad6381624f41b5061`
- **Builds** (`CARGO_PROFILE_RELEASE_DEBUG=1`, `CARGO_PROFILE_RELEASE_STRIP=none`; see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=510eaff17567423bc7dfad49b8b661d6cc165b64b4a5f85c636f828c0b068c0a` (`58.66s`)
  - `b_release` (`--no-default-features`): `sha256=0723fbd8d8a6b745e1931dc5edd8c2c63c01dd1a7e42e39f82f27016b321391b` (`47.48s`)
  - `a_bench` (`--features bench`): `sha256=165501eda2fb2e62ad23d540b4fb88cb25e63e8b85912c5551abed7dfda6038f` (`51.69s`)
  - `b_bench` (`--features bench`): `sha256=7bcb4de0050bcf856419c7938a23e18db1e57a7cd0b2311b3260caef620b8904` (`51.71s`)
- **Runner**: `run_r2_ab_z3.py` (38 planned / 38 completed runs, `rc = 0`; `builds.json`, `runs.csv`, and `summary.json` copied verbatim from the verified archive). The `perf` report fix from R1 is built into `run_r2_ab_z3.py`, so all 4 Suite 3 `perf-worker-self.txt` reports completed in the single pass.
- **Verified archive (retained locally off-repo)**: `step3-r2-ab-z3-results.tar.gz` (`120,449` B, `sha256sum = 18e4c65af24017741f7096a62ade4ddd266079f6629281b33d90d9d839724d92`; `complete: true`, `failed: false`, `runs_started: 38`, `38/38` `result.json` + `run-metadata.json` verified `rc = 0`, `4/4` `perf-worker-self.txt` reports OK).
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: Release A/B (`--no-default-features`, 30 runs, 3 interleaved pairs)

Pure WAL cells run on a `1 GiB` segment (`2 GiB` target SST, `warmup = 0s`, `measurement = 2s`). `pitr_c512_1k_512m_t8` runs on a `512 MiB` segment (`512 MiB` target SST, `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`, `warmup = 2s`, `measurement = 10s`).

| Cell | Arm A TPS (mean) | Arm B TPS (mean) | `Δ` TPS (B wins) | P99 `Δ` | P99.9 `Δ` | Max `Δ` | `cpu/op` A → B (`Δ`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_t12` | 268,023.1 | 267,501.3 | −0.19% (1/3) | +2.05% | +2.60% | −7.59% | 41.16 → 41.31 µs (+0.36%) |
| `c512_256b_t12` | 289,979.9 | 290,579.6 | +0.21% (2/3) | +2.09% | +1.37% | −7.58% | 37.49 → 37.63 µs (+0.39%) |
| `c512_1k_t8` | 238,362.9 | 240,876.5 | **+1.05%** (3/3) | +1.86% | −2.88% | +6.77% | 37.03 → 36.88 µs (−0.42%) |
| `c16_1k` | 69,348.1 | 68,905.2 | −0.64% (0/3) | +1.22% | +0.38% | −76.71% | 44.18 → 44.95 µs (+1.74%) |
| `pitr_c512_1k_512m_t8` | 226,166.6 | 227,835.9 | **+0.74%** (2/3) | −1.78% | −0.66% | −12.24% | 41.49 → 41.51 µs (+0.05%) |

Per-rep TPS values (from `runs.csv`):
- `c512_1k_t12`: A `[266,458.2, 265,827.3, 271,783.7]`, B `[262,321.6, 272,373.0, 267,809.2]`
- `c512_256b_t12`: A `[287,399.8, 295,871.8, 286,668.1]`, B `[288,957.7, 291,368.6, 291,412.4]`
- `c512_1k_t8`: A `[238,726.6, 235,216.4, 241,145.6]`, B `[238,917.7, 241,778.3, 241,933.5]`
- `c16_1k`: A `[69,072.2, 68,765.6, 70,206.4]`, B `[68,964.4, 68,249.5, 69,501.6]`
- `pitr_c512_1k_512m_t8`: A `[224,932.0, 226,492.7, 227,075.0]`, B `[228,136.7, 228,394.6, 226,976.4]`

## Suite 2: Diagnostics (`--features bench`, 4 runs, `n = 1`)

> Diagnostic runs (`--profile --mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`) are strictly for internal attribution, not unprofiled throughput scores.

### Retirement Stage & R1/R2 Counters

| Run ID | TPS | `ret_cpu%` | `ret_ns/ticket` | `batches` | `entries` | `extracted_spills` | `batch_ops_spills` | `items_spills` | `owner_switches` | `pinned_fallback` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | 241,471.7 | 12.139% | 620.37 | 10,624 | 484,245 | 9,182 (86.4%) | 9,182 (86.4%) | 0 | 0 | 0 |
| `diag_c512_1k_t12_b_r1` | 245,805.1 | 12.253% | **558.98 (−9.9%)** | 10,861 | 492,788 | 9,403 (86.6%) | 9,403 (86.6%) | 0 | 0 | 0 |
| `diag_c512_256b_t12_a_r1` | 253,000.0 | 11.992% | 634.10 | 13,721 | 506,981 | 11,347 (82.7%) | 11,347 (82.7%) | 0 | 0 | 0 |
| `diag_c512_256b_t12_b_r1` | 256,949.3 | 11.313% | **561.71 (−11.4%)** | 13,914 | 515,154 | 11,312 (81.3%) | 11,312 (81.3%) | 0 | 0 | 0 |

### Owner Batch Length Histogram (`retire_owner_batch_len_hist`)

| Run ID | `1` | `2..=4` | `5..=8` | `9..=16` | `17..=32` | `33..=64` | `65..=128` | `129+` | `1..=64` | `1..=128` | `>16` Spill |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | 0 (0.0%) | 16 (0.2%) | 140 (1.3%) | 1,286 (12.1%) | 2,419 (22.8%) | **4,470 (42.1%)** | 2,143 (20.2%) | 150 (1.4%) | 78.4% | 98.6% | **86.4%** |
| `diag_c512_1k_t12_b_r1` | 1 (0.0%) | 13 (0.1%) | 142 (1.3%) | 1,302 (12.0%) | 2,599 (23.9%) | **4,483 (41.3%)** | 2,151 (19.8%) | 170 (1.6%) | 78.6% | 98.4% | **86.6%** |
| `diag_c512_256b_t12_a_r1` | 1 (0.0%) | 27 (0.2%) | 396 (2.9%) | 1,950 (14.2%) | **5,243 (38.2%)** | 4,312 (31.4%) | 1,676 (12.2%) | 116 (0.8%) | 86.9% | 99.2% | **82.7%** |
| `diag_c512_256b_t12_b_r1` | 3 (0.0%) | 31 (0.2%) | 375 (2.7%) | 2,193 (15.8%) | **5,068 (36.4%)** | 4,397 (31.6%) | 1,741 (12.5%) | 106 (0.8%) | 86.7% | 99.2% | **81.3%** |

### Retirement Mutex Hold & Wait Times (`mutex_lock_diagnostics`)

| Run ID | Lock | `acq` | `contended_est` | Avg hold µs | P50 / P99 hold ns | Est total hold ms | Est total wait ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | `resource_ledger_retire` | 10,624 | 0 | 11.62 | 16,384 / 32,768 | 123.49 | 0.78 |
| `diag_c512_1k_t12_b_r1` | `resource_ledger_retire` | 10,861 | 0 | **7.83 (−32.6%)** | **8,192** / 32,768 | **85.04** | 0.76 |
| `diag_c512_1k_t12_a_r1` | `reservation_owner_retire` | 10,624 | 1,216 | 13.79 | 16,384 / 32,768 | 146.52 | 2.06 |
| `diag_c512_1k_t12_b_r1` | `reservation_owner_retire` | 10,861 | 963 | **9.92 (−28.0%)** | 16,384 / 32,768 | **107.78** | 1.32 |
| `diag_c512_1k_t12_a_r1` | `v8_ticket_resources_retire` | 21,248 | 192 | 1.89 | 2,048 / 8,192 | 40.10 | 1.84 |
| `diag_c512_1k_t12_b_r1` | `v8_ticket_resources_retire` | 21,722 | 128 | 1.94 (+2.7%) | 2,048 / 16,384 | 42.10 | 1.85 |
| `diag_c512_256b_t12_a_r1` | `resource_ledger_retire` | 13,721 | 0 | 8.87 | 8,192 / 32,768 | 121.71 | 1.03 |
| `diag_c512_256b_t12_b_r1` | `resource_ledger_retire` | 13,914 | 0 | **7.00 (−21.1%)** | 8,192 / 32,768 | **97.35** | 1.03 |
| `diag_c512_256b_t12_a_r1` | `reservation_owner_retire` | 13,721 | 2,051 | 11.06 | 16,384 / 32,768 | 151.72 | 2.11 |
| `diag_c512_256b_t12_b_r1` | `reservation_owner_retire` | 13,914 | 1,410 | **9.05 (−18.2%)** | 16,384 / 32,768 | **125.92** | 3.10 |
| `diag_c512_256b_t12_a_r1` | `v8_ticket_resources_retire` | 27,442 | 256 | 1.50 | 2,048 / 4,096 | 41.10 | 2.45 |
| `diag_c512_256b_t12_b_r1` | `v8_ticket_resources_retire` | 27,828 | 64 | 1.63 (+8.8%) | 2,048 / 16,384 | 45.34 | 2.33 |

## Suite 3: Release `perf` (`wal-io-worker` user-space self weight, `n = 1`)

User-space `cpu-clock:u` at `397 Hz` with `dwarf,8192` (~`4K` samples per run, `displayed_self_sum = 7.43%–8.43%`; `n = 1` per cell, so treat small shifts as directional).

| Run ID | Displayed self sum | `flush_durable_batch` raw (renorm) | `HashMap<u64, WalV7*>` raw (renorm) | `RawTable::remove` raw (renorm) | `v7::admission` retirement group raw (renorm) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `perf_c512_1k_t12_a_r1` | 7.95% | 0.38% (4.78%) | 0.19% (2.39%) | 0.00% (0.00%) | 0.81% (10.19%) |
| `perf_c512_1k_t12_b_r1` | 8.43% | 0.33% (3.91%) | **0.00% (0.00%)** | 0.10% (1.19%) | 0.80% (9.49%) |
| `perf_c512_256b_t12_a_r1` | 7.43% | 0.38% (5.11%) | 0.16% (2.15%) | 0.00% (0.00%) | 0.83% (11.17%) |
| `perf_c512_256b_t12_b_r1` | 7.46% | 0.42% (5.63%) | **0.00% (0.00%)** | 0.06% (0.80%) | 0.84% (11.26%) |

The `v7::admission` retirement group sums `flush_durable_batch`, `retire_durable_batch_with_data_credits`, `HashMap<u64, WalV7*>` / `RawTable<WalV7*>::remove`, `release_image_source_spool`, `drop_glue<WalV7Reservation>`, and `SmallVec::truncate` / `try_grow` on `extracted` and `batch_ops`.

## Next Steps

1. **R3**: Reuse worker-owned scratch buffers for `extracted` and `batch_ops` (eliminating the **`81.3%–86.6%`** heap spill rate across `10.9K–13.9K` owner batches per `2s`, plus the remaining `SmallVec::truncate` / `SmallVec::try_grow` overhead seen in `perf`), while keeping `owner_switches = 0` and `pinned_fallback = 0` fast paths intact.
