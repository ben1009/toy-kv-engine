# RFC 041 M2 Z3 Multi-Lane Background Incremental Sealing Diagnostic

> **Diagnostic Run Only (`release + bench`)**: This 12-run matrix re-runs the exact
> [PR #983 rotation phase attribution](https://github.com/ben1009/toy-kv-engine/pull/983)
> harness on merged `main` (`401e4cb2`, including PR #984's parallel per-lane background incremental
> sealing) with `release + bench` instrumentation enabled. It is a **diagnostic comparison**, not an
> unprofiled production throughput score.

## 1. Environment and Build

| Parameter | Value |
| --- | --- |
| Source commit | `401e4cb2727299e30d06247498c83ddf00aba51e` (PR #984 squash-merged) |
| CLI patch | `main-prod-pipeline-cli.patch` (SHA-256 `9563f919317440c9084243ebd276a673efbed739db7edfb642f3ea912c3f9133`) |
| Build profile | Single `release + bench` binary (`rustc 1.101.0 (4fe83d837 2026-12-22)`) |
| Machine type | `z3-highmem-16-highlssd` (`us-east1-b`, verified via guest metadata) |
| CPU | 16 vCPU (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), affinity `0..15` |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Dual independent Local NVMe SSDs (`/dev/nvme1n1 -> /mnt/ssd0`, `/dev/nvme2n1 -> /mnt/ssd1`, `ext4 rw,noatime`, no RAID) |
| Workload | `C=1024`, 1 KiB value, 3 s warmup + 20 s measure, 3 interleaved rounds (12 runs) |
| Budgets | 256 MiB aggregate WAL generation, 2 GiB unarchived/spool, `P=4`, `tokio_threads=10`, H4 disabled |
| Production defaults | Unchanged (`1L1W`, H4 disabled) |

### Upfront `fio` Gate (Passed)

| Device | Write BW | Write IOPS | Write clat mean / P99 | `fdatasync` mean / P99 | Threshold |
| --- | ---: | ---: | ---: | ---: | --- |
| `/dev/nvme1n1` (`ssd0`) | 1,343.40 MiB/s | 85,977.6 | 31.01 / 54.02 µs | 14.85 / 113.15 µs | BW ≥ 1,000 MiB/s, `fdatasync` ≤ 40 µs |
| `/dev/nvme2n1` (`ssd1`) | 1,359.83 MiB/s | 87,029.4 | 29.24 / 52.99 µs | 16.17 / 123.39 µs | BW diff 1.21% (≤ 15%) |

## 2. Headline Comparison vs PR #983

PR #984 eliminated the synchronous full-WAL `ReadAndHash` stall on multi-lane rotations, increasing
multi-lane diagnostic TPS by **3.9x–4.35x**, cutting median rotation pause by **99.2%–99.3%**, and
putting **4L2W (+16.1%)** and **2L2W (+13.5%)** ahead of `1L1W` on the same dual-SSD host.

| Arm | Mean TPS (#983 → #984) | TPS Change | Median TPS | P50 / P99 / P99.9 (med) | #983 P99.9 | 20 s Cum. Pause (#983 → #984) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`1L1W`) | 201,473 → **200,302** | −0.6% | 200,399 | 4.32 / 13.58 / 23.44 ms | 21.51 ms | 0.20 s → **0.210 s** |
| B (`2L2W`) | 58,311 → **227,374** | **+289.9%** | 227,190 | 3.72 / 14.29 / 28.69 ms | 2,313.00 ms | 16.14 s → **0.460 s** |
| C (`4L2W`) | 58,252 → **232,575** | **+299.3%** | 232,783 | 3.68 / 14.50 / 30.22 ms | 2,108.31 ms | 16.31 s → **0.582 s** |
| D (`4L4W`) | 47,110 → **204,853** | **+334.8%** | 204,507 | 4.21 / 17.71 / 29.24 ms | 2,207.03 ms | 16.70 s → **0.563 s** |

Per-round TPS:
- `1L1W`: `200,747`, `199,761`, `200,399`
- `2L2W`: `227,959`, `227,190`, `226,974`
- `4L2W`: `236,733`, `228,210`, `232,783`
- `4L4W`: `206,710`, `203,341`, `204,507`

## 3. Acceptance Gate Summary

| Gate | Target | `1L1W` | `2L2W` | `4L2W` | `4L4W` | Status |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| Incremental seal hit rate | ≥ 99% | 66/66 (100.0%) | 87/87 (100.0%) | 101/101 (100.0%) | 99/99 (100.0%) | **PASS** |
| Non-growing scan backlog | Tail flat, 0 pauses | 0.000 → 0.000 MiB | 0.000 → 0.000 MiB | 0.000 → 0.000 MiB | 0.000 → 0.000 MiB | **PASS** |
| Median rotation pause | ≤ 15 ms | 8.78 ms | **15.50 ms** | **16.70 ms** | **16.72 ms** | **NEAR-MISS** (+0.5–1.7 ms) |

All **353/353** rotation events were strictly in-window (`0` cross-window straddling events
excluded), with `0` fallbacks (`fallback_reason = "none"`) and `0` quota pauses across all 12 runs.

### Background Incremental Scan Throughput and Tail

| Arm | Rotations (in-win) | `bg_scanned` med / total | Effective Scan Rate (3×20 s) | `tail_bytes` med / P95 / max | Early → Late Tail (med) | Quota Pauses |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`1L1W`) | 66 | 255.48 / 16,830.85 MiB | ~280.5 MiB/s | 0.000 / 0.055 / 0.145 MiB | 0.000 → 0.000 MiB | 0 |
| B (`2L2W`) | 87 | 253.69 / 22,048.84 MiB | ~367.5 MiB/s | 0.000 / 0.000 / 0.055 MiB | 0.000 → 0.000 MiB | 0 |
| C (`4L2W`) | 101 | 235.28 / 23,726.34 MiB | ~395.4 MiB/s | 0.000 / 0.000 / 0.074 MiB | 0.000 → 0.000 MiB | 0 |
| D (`4L4W`) | 99 | 240.97 / 23,868.61 MiB | ~397.8 MiB/s | 0.000 / 0.000 / 0.031 MiB | 0.000 → 0.000 MiB | 0 |

The parallel per-lane incremental scanners easily kept pace with sustained foreground writes
(~395–398 MiB/s background scan rate on 4-lane configurations), leaving **0.000 MiB** median and P95
unscanned tail at rotation handover.

## 4. Strictly-in-Window Rotation Phase Breakdown (Median ms)

All figures below are medians over strictly-in-window rotation events. **Parent phases**
(`admission_stopped`, `seal_total`, `seal_prepare`, `install_successor`) enclose their child phases
and must not be summed together with them.

| Phase | Role | `1L1W` (n=66) | `2L2W` (n=87) | `4L2W` (n=101) | `4L4W` (n=99) |
| --- | --- | ---: | ---: | ---: | ---: |
| `admission_stopped_clipped_ms` | Parent | 8.78 | 15.50 | 16.70 | 16.72 |
| `seal_total_full_ms` | Parent | 8.76 | 15.50 | 16.70 | 16.72 |
| `seal_wait_state_lock_full_ms` | Step | 0.00 | 0.00 | 0.00 | 0.00 |
| `seal_prepare_full_ms` | Parent | 5.40 | 8.22 | 7.93 | 7.21 |
| `seal_read_and_hash_full_ms` | Child of prepare | 0.00 | **4.36** | **3.86** | **3.47** |
| `seal_stage_sidecar_full_ms` | Child of prepare | 0.00 | 3.47 | 3.43 | 3.11 |
| `seal_truncate_sync_wal_full_ms` | Step | 0.00 | 0.25 | 0.47 | 0.47 |
| `seal_publish_sidecar_full_ms` | Step | 0.00 | 0.18 | 0.35 | 0.35 |
| `seal_persist_manifest_full_ms` | Step | 0.00 | 0.77 | 0.90 | 0.91 |
| `install_successor_full_ms` | Parent | 1.73 | 2.27 | 3.81 | 3.90 |
| `seal_create_successor_wal_full_ms` | Child of install | 0.00 | 1.45 | 2.58 | 2.57 |
| `seal_start_successor_workers_full_ms` | Child of install | 0.00 | 0.61 | 0.97 | 1.05 |

`admission_stopped_clipped_ms` percentiles (P95 / max):
- `1L1W`: `16.27 ms` / `23.88 ms`
- `2L2W`: `19.73 ms` / `22.58 ms`
- `4L2W`: `22.63 ms` / `26.65 ms`
- `4L4W`: `20.65 ms` / `23.59 ms`

Run-level mean timings for phases emitted on `runs.csv` (not separately attached to each rotation
event):
- `rfs_v8_seal_sync_wal_mean_ms`: `1L1W` `0.00 ms`, `2L2W` `0.02 ms`, `4L2W` `0.02 ms`, `4L4W` `0.03 ms`
- `rfs_v8_seal_persist_active_boundary_mean_ms`: `1L1W` `0.35 ms`, `2L2W` `0.30 ms`, `4L2W` `0.74 ms`, `4L4W` `0.57 ms`
- `rfs_v8_seal_install_sidecar_mean_ms`: `1L1W` `0.40 ms`, `2L2W` `2.58 ms`, `4L2W` `2.75 ms`, `4L4W` `2.91 ms`

*(Note: `1L1W` shows `0.00 ms` on several multi-lane-only sub-phase timers because single-lane
rotation only populates `prepare`, `install_successor`, `seal_total`, and `admission_stopped`.)*

### Why Multi-Lane Median Pause Is 15.5–16.7 ms

With background scanning eliminating 99.8% of `ReadAndHash` (`2,040–2,206 ms → 3.47–4.36 ms`), the
remaining `15.5–16.7 ms` is split across **sequential per-lane rotation work** (`L=2` or `L=4`
lanes processed one-by-one while commit admission is stopped):

1. `seal_read_and_hash_full_ms` (`3.47–4.36 ms`): `inc.state.finish()` finalization, header
   encoding, validation, and sidecar SHA-256 over the full generation.
2. `seal_stage_sidecar_full_ms` (`3.11–3.47 ms`): staging and syncing each lane's `.seal` temp file.
3. `seal_create_successor_wal_full_ms` (`1.45–2.58 ms`): allocating and initializing each lane's
   empty successor WAL file.
4. `seal_start_successor_workers_full_ms` (`0.61–1.05 ms`): spawning successor WAL I/O workers.
5. `seal_persist_manifest_full_ms` (`0.77–0.91 ms`) + `seal_truncate_sync_wal_full_ms` +
   `seal_publish_sidecar_full_ms` (~`0.43–0.82 ms`).

Even at `15.5–16.7 ms` median pause, **2L2W (`0.46 s / 20 s`)** and **4L2W (`0.58 s / 20 s`)**
spend only **2.3%–2.9%** of the measurement window paused (down from **80.7%–81.6%** in PR #983).

## 5. CPU, Storage, and In-Window vs Post-Exit Inventories

Thread CPU (`wal_worker`, `tokio`, `inc_seal`, `other`) and device metrics (`B/op`, `IOPS/op`, `WA`)
are **steady-window rates divided by full-window TPS**.

| Arm | `proc` CPU/op | `wal_worker` CPU/op | `tokio` CPU/op | `inc_seal` CPU/op (max threads) | `other` CPU/op | Device B/op | IOPS/op | WA |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`1L1W`) | 51.26 µs | 3.77 µs | 38.92 µs | 4.30 µs (2) | 4.07 µs | 6,597.9 | 0.150 | 6.314 |
| B (`2L2W`) | 49.12 µs | 5.58 µs | 33.25 µs | 4.97 µs (4) | 5.14 µs | 7,145.2 | 0.256 | 6.838 |
| C (`4L2W`) | 49.61 µs | 5.60 µs | 32.65 µs | 5.25 µs (8) | 5.95 µs | 7,460.5 | 0.268 | 7.140 |
| D (`4L4W`) | 55.18 µs | 8.35 µs | 33.52 µs | 5.90 µs (8) | 7.26 µs | 8,417.0 | 0.397 | 8.055 |

In-window counters vs post-exit file inventories (means across 3 rounds; kept separate because
post-exit inventories include post-deadline drain and compaction):

| Arm | In-Window `flush_build_sst.count` | In-Window `archive_total.count` | Post-Exit `sst_count` | Post-Exit `archWal` | Post-Exit `archSeal` | Post-Exit `remWal` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`1L1W`) | 23.0 | 23.0 | 103.0 | 28.0 | 28.0 | 0.0 |
| B (`2L2W`) | 30.0 | 59.0 | 114.7 | 68.0 | 68.0 | 6.0 |
| C (`4L2W`) | 34.3 | 135.7 | 107.0 | 157.7 | 157.7 | 13.3 |
| D (`4L4W`) | 34.0 | 134.3 | 91.0 | 154.7 | 154.7 | 12.0 |

`inc_seal` threads (`v8-inc-seal*` + `v8-inc-aux*`) consumed `4.30–5.90 µs/op` (~8%–11% of total
process CPU), with `4L2W` still achieving lower total `process_cpu_us_per_op` (`49.61 µs`) than
`1L1W` (`51.26 µs`).

## 6. Next Steps

1. Run unprofiled **Z3 Dual-SSD full production pipeline acceptance** (PR #981 equivalent, without
   `bench` feature instrumentation) to establish official production TPS/P99.9 numbers across
   `1L1W`, `2L2W`, `4L2W`, and `4L4W`.
2. To push multi-lane median rotation pause cleanly below `10–15 ms`, parallelize the remaining
   per-lane sequential rotation steps (`inc.state.finish()` + sidecar staging + successor WAL
   creation) and consider decoupling `archive_interval` / larger per-lane segment budgets so
   rotations occur less frequently.
3. Also note that `inc_seal` CPU (`4.30–5.90 µs/op`) and background `flush_build_sst` / compaction
   work are now the primary areas worth evaluating once unprofiled acceptance numbers are recorded.
