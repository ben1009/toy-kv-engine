# RFC 041 Dual-SSD RAID0 vs Same-VM Single-SSD Control Report (2026-12-29)

Clean zero-code-change control experiment on `main` commit
`829cb6b47b060cfdb332b608bc3d102598e93b3f` (immediately after PR #937) to
separate single-NVMe SSD saturation from shared-lock contention
(`mvcc_sequencer` / `WalV7ResourceLedger`) and per-lane batch fragmentation.

- **Matrix**: 95 ToyKV runs (`60 RAID0 Release + 5 RAID0 Diag + 30 Same-VM Single-SSD Release`)
  plus 2 `fio` micro-checks (`fio-raid0`, `fio-single`). Zero source patches
  (`source_patch_sha256: null`).
- **Archive**: verified off-repo (`dual-ssd-control-z3.tgz`, 212 KiB, SHA-256
  `b1599cd0e0532461fd6f89b68813d2f6c62d9f4d38d94b371c12ab70d21ce0d6`).
- **Scope**: single Z3 VM testing Dual-SSD RAID0 (`/dev/md127` across
  `/dev/nvme1n1` + `/dev/nvme2n1`, 512K chunk, `ext4 rw,noatime,stripe=256`)
  followed by Same-VM Single-SSD (`/dev/nvme1n1`, `ext4 rw,noatime`). No
  production code or parameter changes and no RocksDB comparison.

## Executive Summary

**Verdict: the experiment strongly supports the software-side bottleneck
hypothesis (`mvcc_sequencer` + `WalV7ResourceLedger` contention and per-lane
batch fragmentation) at `L=4`, though independent per-lane multi-SSD mounts
remain untested.**

- Even though Dual-SSD RAID0 split write load evenly **50/50** across both NVMe
  devices, dropping per-NVMe busy utilization from **`95.4%–97.5%` →
  `70.7%–78.8%`** (`write_await_ms`: `0.022 → 0.021 ms`), **`L=4` TPS did not
  break 400k** and stayed within **`-3.21%` to `+0.88%`** of Same-VM
  Single-SSD:
  - `C512` Arm `E`: Single `362.0k` vs RAID0 `361.9k` (`-0.02%`).
  - `C1024` Arm `E`: Single `380.9k` vs RAID0 `368.7k` (`-3.21%`).
  - `C2048` Arm `E`: Single `387.0k` vs RAID0 `390.5k` (`+0.88%`).
- Note that RAID0 shares a single `ext4` filesystem/journal across both NVMe
  devices and increased `fio` mean `fdatasync` latency by **`+19.5%`**
  (`42.95 → 51.31 µs`), so storage-side effects cannot be ruled out completely
  until independent per-lane mounts are tested.
- `diag` (`C1024`) mutex contention on Dual-SSD RAID0 closely tracked PR #937's
  Single-SSD baseline: all `L=4` arms (`C..E`) matched within **`≤1.2 pp`**
  (`mvcc_sequencer` `E`: **`-0.07 pp`**, `resource_ledger_admission` `E`:
  **`-0.28 pp`**, `resource_ledger_retire` `D`/`E`: **`-1.18 pp` / `+1.18 pp`**),
  while `mvcc_sequencer` differed by **`-3.57 pp`** in `A` (`29.41%` vs
  `32.98%`) and **`-1.93 pp`** in `B` (`22.97%` vs `24.90%`).
  - `mvcc_sequencer` (Arm `E`): **`45.32%` (`1,858.5 ms` hold)** vs PR #937
    Single-SSD **`45.39%` (`1,864.0 ms` hold)**.
  - `resource_ledger_admission` (Arm `E`): **`12.19%` (`445.6 ms` wait)** vs
    **`12.47%` (`390.3 ms` wait)**.
  - `resource_ledger_retire` (Arms `D` / `E`): **`12.81%` / `14.18%`** vs
    **`13.99%` / `13.00%`**.
- **Action**: prioritize shrinking `mvcc_sequencer` critical sections,
  sharding/batching `WalV7ResourceLedger` accounting, and reducing multi-lane
  batch fragmentation **before** investing in multi-NVMe per-lane mounts.

## Host, Storage, Build, and Caveats

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,672 KiB RAM) |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Phase 1 (RAID0) | `/dev/md127` (`raid0`, 2 devices: `/dev/nvme1n1` + `/dev/nvme2n1`, 512K chunk), `ext4 rw,noatime,stripe=256` |
| Phase 2 (Single) | `/dev/nvme1n1` (solo NVMe after stopping `mdadm` and reformatting), `ext4 rw,noatime` |
| Source commit | `829cb6b47b060cfdb332b608bc3d102598e93b3f` (clean, no patch) |
| `release` binary | `--locked --release --no-default-features --bin write-perf` (`sha256: 5e47178a...`, `54.66 s`, reused across both phases) |
| `diag` binary | `--locked --release --features bench --bin write-perf` (`sha256: 9346ec10...`, `48.16 s`) |
| Toolchain note | `host-metadata.json` recorded `default_rustc_version` `1.101.0` before Cargo auto-installed the repo-pinned `nightly-2026-12-01` (`1.102.0-nightly`, `75a3786af 2026-11-30`) during build |
| Workload | `wal_async_point`, `--value-size 1024`, `--tokio-threads 12`, `--pitr-max-segment-bytes 1073741824` (1 GiB), `--target-sst-size 2147483648` (2 GiB), `--latency-sample-every 10`, `--timed-steady --warmup-secs 0 --measurement-secs 2` |
| Diskstats metrics | Corrected Linux `iostats` formulas: `write_await_ms = write_ticks / writes_completed` (`fields[10] / fields[7]`); `flush_await_ms = flush_ticks / flushes_completed` (`fields[19] / fields[18]`); `avg_qd = weighted_io_ms / dt_ms`; `util_pct = 100 * io_ms / dt_ms` |
| Cloud lifecycle | Provisioned `2026-12-29T01:51:29Z`, destroyed cleanly after local archive verification (`2026-12-29T02:06:35Z`); all 6 `gcloud` absence checks empty |

### Caveats

1. **Incremental `.seal` mismatch (`L=1` vs `L>1`)**: Arm `A` (`L=1`,
   `v8_header_flags=1`) enables incremental `.seal` encoding; multi-lane arms
   `B..E` (`L=2/4`, `v8_header_flags=3`) do not.
2. **RAID0 shared-journal & cross-disk `fdatasync` overhead**: Unlike future
   RFC 041 M3 per-lane independent mounts, RAID0 shares one `ext4` filesystem
   and journal across both disks. The `fio` check below measures **+19.5% higher
   mean `fdatasync` latency** on RAID0 (`51.31` vs `42.95 µs`), which directly
   tracks Arm `A` (`L=1`, single serialized writer) regressing **`-12.95%` to
   `-18.93%`** on RAID0. Even accounting for that penalty, `L=4` has plenty of
   headroom on each NVMe (`70.7%–78.8%` max util, `0.021 ms` `write_await_ms`)
   and still fails to exceed Single-SSD.
3. **`flush_await_ms` reported `n/a`**: `/proc/diskstats` reported `0` completed
   flushes (`field 18`) on both `nvme*` and `md127` during steady-state runs
   (GCP Local SSD NVMe write-cache/flush behavior).
4. **Multi-lane diagnostic gaps**: as in PR #937, `wal_commit_groups` /
   `wal_commit_bytes` reported `0` for `L>1`, and
   `mvcc_publication_diagnostics` returned `0` samples across `A..E`.

## `fio` Storage Micro-Check (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5s`)

| Phase | Write MiB/s | Write IOPS | Write `clat` Mean (µs) | Write `clat` P99 (µs) | `fdatasync` Mean (µs) | `fdatasync` P99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` (`/dev/nvme1n1`) | 789.21 | 50,509.3 | 35.64 | 90.62 | 42.95 | 108.03 |
| `raid0` (`/dev/md127`) | 716.48 | 45,854.4 | 35.26 | 91.65 | 51.31 | 113.15 |

Raw metrics are in [`fio_summary.json`](fio_summary.json).

## Release Matrix Comparison: Same-VM Single-SSD (2 Rounds) vs Dual-SSD RAID0 (4 Rounds)

### `C512` (512 Concurrent Writers)

| Arm | Phase | Mean TPS | RAID0 Δ% | P50 / P99 / P99.9 (ms) | CPU µs/op | Peak RSS (MiB) | NVMe Agg MiB/s `[n0/n1]` | NVMe Agg IOPS | Prim QD | `write_await` (ms) | NVMe Util `[n0/n1]` (max) |
| --- | --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | --- |
| `A` | Single | 309,666.9 | — | 1.643 / 2.594 / 3.458 | 34.89 | 832.0 | 923.0 | 44,503 | 1.52 | 0.025 | 74.8% |
| `A` | RAID0 | 251,056.7 | -18.93% | 1.946 / 3.796 / 4.619 | 39.71 | 683.7 | 772.8 `[386.4/386.4]` | 51,416 | 3.13 | 0.023 | `[48.3/51.6]` (51.6%) |
| `B` | Single | 388,429.2 | — | 1.263 / 2.459 / 3.274 | 29.41 | 969.6 | 1,360.2 | 115,038 | 2.58 | 0.022 | 91.1% |
| `B` | RAID0 | 374,296.9 | -3.64% | 1.316 / 2.491 / 3.337 | 30.30 | 935.6 | 1,284.2 `[642.0/642.2]` | 100,461 | 2.26 | 0.022 | `[57.3/63.4]` (63.4%) |
| `C` | Single | 360,475.3 | — | 1.371 / 2.556 / 3.289 | 33.31 | 902.5 | 1,599.2 | 170,880 | 3.81 | 0.022 | 97.0% |
| `C` | RAID0 | 357,428.7 | -0.85% | 1.382 / 2.561 / 3.296 | 33.78 | 895.3 | 1,575.0 `[787.5/787.5]` | 166,086 | 3.52 | 0.021 | `[75.1/78.7]` (78.7%) |
| `D` | Single | 354,286.3 | — | 1.388 / 2.678 / 3.411 | 33.93 | 888.1 | 1,615.5 | 177,145 | 3.94 | 0.022 | 97.5% |
| `D` | RAID0 | 350,324.5 | -1.12% | 1.409 / 2.609 / 3.342 | 34.53 | 878.4 | 1,587.1 `[793.5/793.6]` | 172,558 | 3.63 | 0.021 | `[76.6/78.8]` (78.8%) |
| `E` | Single | 362,034.7 | — | 1.343 / 2.912 / 3.606 | 33.06 | 907.6 | 1,561.5 | 160,925 | 3.53 | 0.022 | 95.8% |
| `E` | RAID0 | 361,948.8 | -0.02% | 1.349 / 2.882 / 3.457 | 33.09 | 907.7 | 1,539.3 `[769.6/769.6]` | 154,975 | 3.34 | 0.021 | `[72.2/76.8]` (76.8%) |

### `C1024` (1,024 Concurrent Writers)

| Arm | Phase | Mean TPS | RAID0 Δ% | P50 / P99 / P99.9 (ms) | CPU µs/op | Peak RSS (MiB) | NVMe Agg MiB/s `[n0/n1]` | NVMe Agg IOPS | Prim QD | `write_await` (ms) | NVMe Util `[n0/n1]` (max) |
| --- | --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | --- |
| `A` | Single | 303,709.3 | — | 3.314 / 4.918 / 5.993 | 37.45 | 822.4 | 885.3 | 35,168 | 1.34 | 0.025 | 71.7% |
| `A` | RAID0 | 264,381.7 | -12.95% | 3.702 / 6.667 / 7.634 | 40.17 | 722.3 | 782.8 `[391.3/391.5]` | 44,212 | 2.86 | 0.024 | `[42.4/46.1]` (46.1%) |
| `B` | Single | 379,973.3 | — | 2.620 / 4.581 / 5.765 | 30.14 | 954.1 | 1,235.6 | 77,708 | 1.80 | 0.023 | 82.2% |
| `B` | RAID0 | 376,950.9 | -0.80% | 2.648 / 4.577 / 5.473 | 30.32 | 946.0 | 1,211.0 `[605.6/605.4]` | 71,189 | 1.69 | 0.023 | `[48.7/53.9]` (53.9%) |
| `C` | Single | 370,659.8 | — | 2.565 / 5.372 / 6.474 | 32.64 | 931.5 | 1,426.8 | 123,541 | 2.76 | 0.022 | 92.8% |
| `C` | RAID0 | 368,100.3 | -0.69% | 2.582 / 5.421 / 6.568 | 33.05 | 924.9 | 1,420.3 `[710.2/710.1]` | 122,282 | 2.75 | 0.022 | `[67.2/70.5]` (70.5%) |
| `D` | Single | 358,868.3 | — | 2.802 / 4.077 / 5.441 | 33.33 | 903.8 | 1,563.8 | 163,019 | 3.62 | 0.022 | 96.6% |
| `D` | RAID0 | 359,527.3 | +0.18% | 2.797 / 4.063 / 4.831 | 33.52 | 904.6 | 1,556.2 `[778.0/778.1]` | 159,955 | 3.41 | 0.021 | `[75.6/77.8]` (77.8%) |
| `E` | Single | 380,937.9 | — | 2.606 / 4.621 / 5.524 | 31.63 | 958.4 | 1,581.6 | 156,688 | 3.51 | 0.022 | 95.4% |
| `E` | RAID0 | 368,727.1 | -3.21% | 2.699 / 4.834 / 5.549 | 32.72 | 928.8 | 1,543.0 `[771.4/771.6]` | 153,317 | 3.34 | 0.021 | `[72.2/76.4]` (76.4%) |

### `C2048` (2,048 Concurrent Writers)

| Arm | Phase | Mean TPS | RAID0 Δ% | P50 / P99 / P99.9 (ms) | CPU µs/op | Peak RSS (MiB) | NVMe Agg MiB/s `[n0/n1]` | NVMe Agg IOPS | Prim QD | `write_await` (ms) | NVMe Util `[n0/n1]` (max) |
| --- | --- | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | --- |
| `A` | Single | 302,619.3 | — | 6.698 / 8.610 / 9.709 | 37.96 | 826.2 | 883.9 | 35,919 | 1.35 | 0.025 | 71.4% |
| `A` | RAID0 | 263,026.4 | -13.08% | 7.579 / 10.768 / 11.883 | 40.56 | 725.7 | 781.2 `[390.6/390.5]` | 43,969 | 2.93 | 0.024 | `[42.5/46.1]` (46.1%) |
| `B` | Single | 385,922.5 | — | 5.279 / 9.644 / 10.591 | 29.65 | 976.8 | 1,244.4 | 74,592 | 1.74 | 0.024 | 79.0% |
| `B` | RAID0 | 376,274.1 | -2.50% | 5.393 / 9.840 / 10.877 | 30.34 | 953.1 | 1,202.5 `[601.3/601.2]` | 68,867 | 1.69 | 0.023 | `[47.4/54.5]` (54.5%) |
| `C` | Single | 373,924.0 | — | 4.122 / 15.310 / 16.732 | 32.22 | 947.2 | 1,411.7 | 117,336 | 2.64 | 0.022 | 92.7% |
| `C` | RAID0 | 369,794.3 | -1.10% | 3.942 / 15.621 / 17.212 | 32.75 | 937.3 | 1,402.1 `[701.0/701.0]` | 116,389 | 2.60 | 0.021 | `[65.2/68.9]` (68.9%) |
| `D` | Single | 367,792.9 | — | 4.762 / 11.778 / 12.981 | 32.65 | 933.7 | 1,391.3 | 115,736 | 2.59 | 0.022 | 91.8% |
| `D` | RAID0 | 367,518.2 | -0.07% | 4.783 / 11.695 / 12.907 | 32.76 | 932.9 | 1,380.8 `[690.3/690.5]` | 112,761 | 2.51 | 0.021 | `[63.6/67.4]` (67.4%) |
| `E` | Single | 387,046.2 | — | 5.048 / 9.539 / 10.997 | 31.05 | 978.6 | 1,522.3 | 137,450 | 3.09 | 0.022 | 94.0% |
| `E` | RAID0 | 390,450.7 | +0.88% | 4.865 / 9.961 / 11.336 | 30.94 | 986.4 | 1,492.2 `[746.2/746.1]` | 125,893 | 2.78 | 0.021 | `[66.0/70.7]` (70.7%) |

## Diagnostic Mutex Comparison (`C1024`, PR #937 Single-SSD vs RAID0)

Full RAID0 diagnostic payloads are in [`diag_summary.json`](diag_summary.json).

| Arm | Lock | PR #937 Single Cont (`est_wait`, `est_hold`) | RAID0 Cont (`est_wait`, `est_hold`) |
| --- | --- | --- | --- |
| `A` | `resource_ledger_admission` | 0.09% (42.0 ms, 145.2 ms) | 0.05% (44.1 ms, 136.2 ms) |
| `A` | `mvcc_sequencer` | 32.98% (804.7 ms, 1,623.0 ms) | 29.41% (781.8 ms, 1,556.0 ms) |
| `B` | `resource_ledger_admission` | 3.12% (179.0 ms, 206.2 ms) | 2.61% (159.6 ms, 192.5 ms) |
| `B` | `resource_ledger_retire` | 8.22% (10.6 ms, 178.0 ms) | 9.20% (12.7 ms, 172.8 ms) |
| `B` | `mvcc_sequencer` | 24.90% (656.2 ms, 1,615.3 ms) | 22.97% (625.1 ms, 1,555.5 ms) |
| `C` | `resource_ledger_admission` | 6.97% (227.5 ms, 203.2 ms) | 6.45% (212.9 ms, 213.0 ms) |
| `C` | `resource_ledger_retire` | 12.63% (33.5 ms, 196.7 ms) | 12.46% (37.6 ms, 178.0 ms) |
| `C` | `mvcc_sequencer` | 24.50% (781.8 ms, 1,575.4 ms) | 23.64% (824.1 ms, 1,565.0 ms) |
| `D` | `resource_ledger_admission` | 10.32% (322.7 ms, 209.8 ms) | 10.98% (362.5 ms, 229.2 ms) |
| `D` | `resource_ledger_retire` | 13.99% (43.3 ms, 212.8 ms) | 12.81% (42.8 ms, 220.4 ms) |
| `D` | `mvcc_sequencer` | 28.83% (1,030.5 ms, 1,583.2 ms) | 28.58% (1,070.4 ms, 1,582.8 ms) |
| `E` | `resource_ledger_admission` | 12.47% (390.3 ms, 249.5 ms) | 12.19% (445.6 ms, 234.4 ms) |
| `E` | `resource_ledger_retire` | 13.00% (41.8 ms, 230.2 ms) | 14.18% (39.4 ms, 235.8 ms) |
| `E` | `mvcc_sequencer` | 45.39% (2,359.9 ms, 1,864.0 ms) | 45.32% (2,339.7 ms, 1,858.5 ms) |

Durable batch sizes (`ops/retire_batch`) also match closely: `A`: `52.8` vs
`49.2`, `B`: `25.6` vs `24.5`, `C`: `12.5` vs `12.1`, `D`: `10.2` vs `10.2`,
`E`: `11.8` vs `11.9`.

### Per-Op `mvcc_sequencer` Hold Time (`raid0_diag_c1024`)

| Arm | Ops | Contention | Cumulative Hold (ms) | Hold / Op (µs) |
| --- | ---: | ---: | ---: | ---: |
| `A` (`L=1, P=4`) | 505,799 | 29.41% | 1,556.0 | 3.08 |
| `B` (`L=2, P=4`) | 697,482 | 22.97% | 1,555.5 | 2.23 |
| `C` (`L=4, W=128, P=4`) | 691,412 | 23.64% | 1,565.0 | 2.26 |
| `D` (`L=4, W=256, P=4`) | 666,473 | 28.58% | 1,582.8 | 2.37 |
| `E` (`L=4, W=256, P=6`) | 707,903 | 45.32% | 1,858.5 | 2.63 |

At `2.625 µs/op` (Arm `E`), the serial ceiling implied by the diagnostic
estimate is `1 / 2.625 µs ≈ 381k TPS`, closely matching the observed
`380k–390k TPS` plateau. Because diagnostic probes add overhead, treat this as
strong directional evidence rather than a hard Release upper bound.

## Recommended Optimization Order

1. **P0 — Shrink `mvcc_sequencer` (`write_lock`) critical section**: cumulative
   hold hits `1.56–1.86 s` in a `2 s` diagnostic run and spikes to **`45.32%`**
   contention at `P=6`.
2. **P0 — Per-lane quota / batched accounting in `WalV7ResourceLedger` and
   `reservation_owner`**: eliminates the `0.05% → 12.19%` admission contention
   climb and `12.81%–14.18%` retire contention.
3. **P1 — Reduce multi-lane batch fragmentation / write amplification**:
   reclaim the `49–53 → 10.2` ops/batch drop and `+49%` WAL B/op growth before
   re-testing multi-NVMe scaling.
4. **P2 — Align multi-lane `.seal` and diagnostics**: enable incremental
   `.seal` for `L>1` and populate `wal_commit_groups` /
   `mvcc_publication_diagnostics`.

## Files in This Directory

- `README.md` — this report
- `runs.csv` — per-run metrics for all 95 ToyKV runs
- `builds.json` — clean build SHAs, feature flags, and binary SHA-256 digests
- `host-metadata.json` — host, kernel, RAID0 `mdadm` detail, and single-SSD mount metadata
- `plan.json` — full 95-run schedule
- `summary.json` / `remote-exit.json` — completion and exit verification
- `fio_summary.json` — `fio` micro-check summaries for `raid0` and `single`
- `diag_summary.json` — `raid0_diag_c1024_A..E` mutex, batch, WAL, and storage diagnostics
- `run_dual_ssd_control_z3.py` — exact runner script executed on Z3
