# Z3 Single-SSD R1 Retirement A/B Report (PR #882)

Same-host 38-run A/B evaluation on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`) comparing:

- **Arm A (`a5d08658`)**: Pre-R1 baseline (PR #881 merged, `flush_durable_batch` builds a 3rd `SmallVec<[(u64, WalV7DurableRetirementCredits); 16]>` `items` buffer).
- **Arm B (`e866f4c5`)**: PR #882 R1 (streams `(op.id, *credits)` directly from `batch_ops` via `ExactSizeIterator`, removing the `items` repack buffer, plus 8 `#[cfg(feature = "bench")]` retirement diagnostic counters).

See [PR #881](../z3-v8-worker-cpu-20261226/README.md) for the preceding worker CPU attribution report that motivated R1.

## Executive Summary

1. **R1 measurably reduced retirement lock hold times and sampled per-ticket cost without harming semantics**:
   - `resource_ledger_retire` average hold dropped **`−11.6%`** on `1 KiB` (`12.20 → 10.78 µs`, est total `132.73 → 118.75 ms`) and **`−13.4%`** on `256 B` (`10.41 → 9.02 µs`, est total `140.02 → 125.87 ms`).
   - `reservation_owner_retire` average hold dropped **`−10.1%`** on `1 KiB` (`14.45 → 12.99 µs`, est total `157.13 → 143.08 ms`) and **`−12.1%`** on `256 B` (`12.60 → 11.08 µs`, est total `169.50 → 154.71 ms`).
   - Sampled `retirement` CPU cost fell **`−3.5%`** on `1 KiB` (`659.24 → 635.84 ns/ticket`) and **`−0.9%`** on `256 B` (`663.35 → 657.05 ns/ticket`).
   - Release throughput (3 interleaved A/B pairs) stayed within noise (`−0.62%` to `+0.82%`: `c16_1k` `+0.82%` [3/3], `c512_1k_t12` `+0.33%` [2/3, `cpu/op −1.50%`], `c512_256b_t12` `−0.62%` [1/3], `c512_1k_t8` `−0.27%` [0/3], `pitr_c512_1k_512m_t8` `−0.31%` [1/3]). This matches the expectation that removing only the 3rd `SmallVec` repack is modest compared to repeated `HashMap` lookups and spilling the first two buffers.
2. **R1 diagnostics exposed a massive `SmallVec<16>` spill rate (`81.6%–84.6%`) with zero owner switches or pinned fallbacks**:
   - `diag_c512_1k_t12_b_r1`: **`9,320 / 11,014` (`84.6%`)** owner batches spilled beyond 16 elements (`extracted_spills = 9,320`, `batch_ops_spills = 9,320`, `items_spills = 0`, `owner_switches = 0`, `pinned_fallback = 0`).
   - `diag_c512_256b_t12_b_r1`: **`11,396 / 13,961` (`81.6%`)** owner batches spilled beyond 16 elements (`extracted_spills = 11,396`, `batch_ops_spills = 11,396`, `items_spills = 0`, `owner_switches = 0`, `pinned_fallback = 0`).
   - `1..=64` covers **`81.0%`** (`1 KiB`) and **`87.5%`** (`256 B`) of owner batches; `1..=128` covers **`98.9%`** and **`99.2%`**.
   - These findings directly prioritize **R2** (consolidating repeated `HashMap` lookups inside `finish_durable_batches`) and **R3** (raising/reusing `extracted` and `batch_ops` beyond inline `16`).

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,672 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`; initial bootstrap `/dev/md127` RAID0 was stopped, superblocks zeroed, and `/dev/nvme1n1` reformatted directly before benchmarking). `run_r1_ab_z3.py` rejects `md*`/`dm-*` mount sources and enforces `ext4` + `noatime`.
- **CPU affinity**: `effective_cpus = [0..15]` verified on **`38/38`** runs.
- **Source commits** (clean detached checkouts, zero source patches):
  - Arm A: `a5d086588467495a70e1cdd021158ec43594f135`
  - Arm B: `e866f4c59d6b9be13538ff835863c93a41475a1d`
- **Builds** (`CARGO_PROFILE_RELEASE_DEBUG=1`, `CARGO_PROFILE_RELEASE_STRIP=none`; see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=0a2bd13608ecb3408302d962c7a56c60a985a9015fd8c89a852cbc93303c8ca5` (`58.57s`)
  - `b_release` (`--no-default-features`): `sha256=05dec0ed1742e3468db28f3f22b59548b049a3c7313932cf8559d0ab9925ff5b` (`47.45s`)
  - `a_bench` (`--features bench`): `sha256=f009014ca19f50b02b5a6c5200d76ba9a74542ce6169958180d278963cd8e6e4` (`51.51s`)
  - `b_bench` (`--features bench`): `sha256=31671a846560de8f3e53b55b84588c0d914fab8ab0e31e3884aa166286157804` (`51.7s`)
- **Runner**: `run_r1_ab_z3.py` (38 planned / 38 completed runs, `rc = 0`; `builds.json`, `runs.csv`, and `summary.json` copied verbatim from the verified archive). Note: the initial Suite 3 `sudo -n perf report` skipped `tester`-owned `perf.data` without `-f`, so a separate same-host `perf-rerun` pass ran the 4 short Suite 3 captures using `perf report` as `tester` (with `sudo -n perf report -f` fallback) before teardown.
- **Verified archive (retained locally off-repo)**: `step3-r1-ab-z3-results.tar.gz`, `sha256sum = adbc8fc64612a142edfaf92609a42043e386cef9afb207f874be7a9c7b0ac6d5` (`complete: true`, `failed: false`, `runs_started: 38`, `38/38` `result.json` + `run-metadata.json` verified `rc = 0`, `4/4` `perf-rerun` reports OK).
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: Release A/B (`--no-default-features`, 30 runs, 3 interleaved pairs)

Pure WAL cells run on a `1 GiB` segment (`2 GiB` target SST, `warmup = 0s`, `measurement = 2s`). `pitr_c512_1k_512m_t8` runs on a `512 MiB` segment (`512 MiB` target SST, `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`, `warmup = 2s`, `measurement = 10s`).

| Cell | Arm A TPS (mean) | Arm B TPS (mean) | `Δ` TPS (B wins) | P99 `Δ` | P99.9 `Δ` | Max `Δ` | `cpu/op` A → B (`Δ`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_t12` | 267,245.1 | 268,124.0 | **+0.33%** (2/3) | +3.44% | −1.43% | +4.39% | 41.50 → 40.88 µs (**−1.50%**) |
| `c512_256b_t12` | 302,640.1 | 300,772.8 | −0.62% (1/3) | +2.05% | +2.00% | −8.27% | 36.48 → 36.37 µs (−0.30%) |
| `c512_1k_t8` | 240,344.7 | 239,702.3 | −0.27% (0/3) | −0.30% | +2.79% | −7.17% | 36.78 → 36.85 µs (+0.20%) |
| `c16_1k` | 70,022.7 | 70,598.0 | **+0.82%** (3/3) | +0.28% | −3.14% | −12.43% | 44.21 → 44.06 µs (−0.34%) |
| `pitr_c512_1k_512m_t8` | 227,147.6 | 226,452.9 | −0.31% (1/3) | +0.19% | +1.23% | +4.65% | 41.38 → 41.42 µs (+0.09%) |

Per-rep TPS values (from `runs.csv`):
- `c512_1k_t12`: A `[272,353.5, 264,827.7, 264,554.1]`, B `[264,107.6, 271,993.2, 268,271.3]`
- `c512_256b_t12`: A `[299,785.9, 304,217.5, 303,916.9]`, B `[301,116.7, 303,027.3, 298,174.4]`
- `c512_1k_t8`: A `[240,713.0, 239,784.7, 240,536.5]`, B `[240,652.0, 239,511.1, 238,943.9]`
- `c16_1k`: A `[69,885.5, 70,003.4, 70,179.1]`, B `[70,499.3, 70,623.9, 70,670.9]`
- `pitr_c512_1k_512m_t8`: A `[226,018.2, 227,250.6, 228,173.9]`, B `[227,095.4, 226,498.8, 225,764.4]`

## Suite 2: Diagnostics (`--features bench`, 4 runs, `n = 1`)

> Diagnostic runs (`--profile --mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`) are strictly for internal attribution, not unprofiled throughput scores.

### Retirement Stage & R1 Counters

| Run ID | TPS | `ret_cpu%` | `ret_ns/ticket` | `batches` | `entries` | `extracted_spills` | `batch_ops_spills` | `items_spills` | `owner_switches` | `pinned_fallback` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | 238,810.8 | 12.386% | 659.24 | — | — | — | — | — | — | — |
| `diag_c512_1k_t12_b_r1` | 236,279.2 | 12.692% | **635.84 (−3.5%)** | 11,014 | 473,529 | 9,320 (84.6%) | 9,320 (84.6%) | 0 | 0 | 0 |
| `diag_c512_256b_t12_a_r1` | 261,001.8 | 13.169% | 663.35 | — | — | — | — | — | — | — |
| `diag_c512_256b_t12_b_r1` | 253,528.1 | 12.674% | **657.05 (−0.9%)** | 13,961 | 508,336 | 11,396 (81.6%) | 11,396 (81.6%) | 0 | 0 | 0 |

### Owner Batch Length Histogram (`retire_owner_batch_len_hist`, Arm B)

| Workload | `1` | `2..=4` | `5..=8` | `9..=16` | `17..=32` | `33..=64` | `65..=128` | `129+` | `>16` Spill Rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1 KiB` (11,014) | 1 (0.0%) | 24 (0.2%) | 201 (1.8%) | 1,468 (13.3%) | 2,814 (25.5%) | **4,417 (40.1%)** | 1,963 (17.8%) | 126 (1.1%) | **84.6%** |
| `256 B` (13,961) | 2 (0.0%) | 31 (0.2%) | 436 (3.1%) | 2,096 (15.0%) | **5,286 (37.9%)** | 4,368 (31.3%) | 1,636 (11.7%) | 106 (0.8%) | **81.6%** |

### Retirement Mutex Hold & Wait Times (`mutex_lock_diagnostics`)

| Run ID | Lock | `acq` | `contended_est` | Avg hold µs | P50 / P99 hold ns | Est total hold ms | Est total wait ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | `resource_ledger_retire` | 10,875 | 0 | 12.20 | 16,384 / 32,768 | 132.73 | 0.82 |
| `diag_c512_1k_t12_b_r1` | `resource_ledger_retire` | 11,014 | 0 | **10.78 (−11.6%)** | 16,384 / 32,768 | **118.75** | 0.77 |
| `diag_c512_1k_t12_a_r1` | `reservation_owner_retire` | 10,875 | 1,093 | 14.45 | 16,384 / 32,768 | 157.13 | 1.65 |
| `diag_c512_1k_t12_b_r1` | `reservation_owner_retire` | 11,014 | 1,216 | **12.99 (−10.1%)** | 16,384 / 65,536 | **143.08** | 1.61 |
| `diag_c512_1k_t12_a_r1` | `v8_ticket_resources_retire` | 21,750 | 320 | 1.87 | 2,048 / 16,384 | 40.77 | 3.13 |
| `diag_c512_1k_t12_b_r1` | `v8_ticket_resources_retire` | 22,028 | 64 | 1.79 | 2,048 / 8,192 | 39.42 | 1.96 |
| `diag_c512_256b_t12_a_r1` | `resource_ledger_retire` | 13,455 | 0 | 10.41 | 16,384 / 32,768 | 140.02 | 0.98 |
| `diag_c512_256b_t12_b_r1` | `resource_ledger_retire` | 13,961 | 0 | **9.02 (−13.4%)** | 8,192 / 32,768 | **125.87** | 1.14 |
| `diag_c512_256b_t12_a_r1` | `reservation_owner_retire` | 13,455 | 1,473 | 12.60 | 16,384 / 32,768 | 169.50 | 2.59 |
| `diag_c512_256b_t12_b_r1` | `reservation_owner_retire` | 13,961 | 1,472 | **11.08 (−12.1%)** | 16,384 / 32,768 | **154.71** | 1.90 |
| `diag_c512_256b_t12_a_r1` | `v8_ticket_resources_retire` | 26,910 | 64 | 1.56 | 2,048 / 4,096 | 41.91 | 2.21 |
| `diag_c512_256b_t12_b_r1` | `v8_ticket_resources_retire` | 27,922 | 192 | 1.51 | 2,048 / 4,096 | 42.28 | 2.40 |

## Suite 3: Release `perf` (`perf-rerun`, `wal-io-worker` user-space self weight, `n = 1`)

User-space `cpu-clock:u` at `397 Hz` with `dwarf,8192` (~`4K` samples, `displayed_self_sum = 7.85%–8.49%`; `n = 1` per cell, so treat small shifts as directional).

| Run ID | Displayed self sum | `flush_durable_batch` raw (renorm) | Total retirement group raw (renorm) |
| --- | ---: | ---: | ---: |
| `perf_c512_1k_t12_a_r1` | 8.49% | 0.67% (7.89%) | 1.00% (11.78%) |
| `perf_c512_1k_t12_b_r1` | 8.40% | 0.44% (5.24%) | 0.76% (9.05%) |
| `perf_c512_256b_t12_a_r1` | 8.28% | 0.48% (5.80%) | 0.73% (8.82%) |
| `perf_c512_256b_t12_b_r1` | 7.85% | 0.54% (6.88%) | 0.87% (11.08%) |

## Next Steps

1. **R2 (highest priority)**: Consolidate repeated `HashMap` lookups inside `WalV7ResourceLedger::finish_durable_batches` (`owner_reservations.get_mut` / `.get` / `.remove` plus `state.reservations.get` / `.insert` / `.remove` per ticket under both locks).
2. **R3**: Eliminate the **`81.6%–84.6%`** heap spill rate on `extracted` and `batch_ops` (`9,320 / 11,014` on `1 KiB`, `11,396 / 13,961` on `256 B`, with `owner_switches = 0` and `pinned_fallback = 0`) — raising the inline cap to `64` covers `81.0%–87.5%`, or reusing worker-owned scratch buffers avoids heap allocation/free across `11K–14K` batches per `2s`.
