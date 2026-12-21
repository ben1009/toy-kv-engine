# RFC 039 / Issue #763: Final Zero-Env Production-Default Acceptance (`W=512`, Z3 1 SSD)

- **Source commit**: `a0cb5bf93adf262f5dceb848757e43c480e941c9` (`main` after merging PR #813)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, kernel `7.0.0-1021-gcp`, `x86_64`)
- **Matrix**: **42 formal Release runs** (`--release --no-default-features --locked`, 3 reps × 7 cells × 2 arms) + **1 zero-env diagnostic run** (`bench` feature, `043-diag-c128_point-r1-arm_b`)
- **Peak RSS measurement**: exact child `ru_maxrss` via `os.wait4(proc.pid, 0)` on every run (`peak_rss_mib = ru_maxrss / 1024`)
- **Production code changes**: None. This report verifies the merged production defaults in PR #813.

## Arms

| Arm | Environment | Effective Configuration |
| --- | --- | --- |
| `arm_a` (rollback) | `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=32` | `NativeAsync`, `W=32`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=0` |
| **`arm_b` (production default)** | **`{}` (zero `TOYKV_*` env vars)** | **`NativeAsync`, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=0`** |

## Formal Release Results (3-rep means, `--no-default-features`)

| Cell | `arm_a` TPS (`W=32`) | **`arm_b` TPS (zero-env `W=512`)** | **B vs A** | `arm_a` / **`arm_b`** RSS MiB | **B−A RSS** |
| --- | ---: | ---: | ---: | ---: | ---: |
| `c1_point` | 9,832.9 | **9,010.0** | −8.37% | 69.50 / **69.90** | +0.40 |
| `c16_point` | 80,241.7 | **80,513.7** | +0.34% | 115.69 / **116.07** | +0.38 |
| `c128_point` | 120,262.3 | **181,763.0** | **+51.14%** | 215.36 / **205.70** | **−9.66** |
| `c512_point` | 120,404.9 | **204,723.0** | **+70.03%** | 278.76 / **207.50** | **−71.26** |
| `batch64` | 1,276,746.1 | **1,276,791.6** | **+0.00%** | 795.21 / **795.67** | +0.46 |
| `mixed` | 159,494.2 | **157,816.0** | −1.05% | 180.25 / **180.47** | +0.22 |
| `rotation_c256` | 120,846.6 | **207,943.3** | **+72.07%** | 204.00 / **189.27** | **−14.73** |

### Latency, CPU, and Device NVMe Write Metrics (3-rep means)

| Cell | Arm | CPU µs/put | P50 µs | P99 µs | P99.9 µs (mean / median / max) | Device NVMe MiB/s | **Bytes/op** |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1_point` | A / **B** | 61.95 / **66.76** | 96.1 / **108.8** | 216.0 / **215.4** | 357 / 351 / 370 · **346 / 343 / 358** | 154.3 / **142.9** | 16,946.9 / **17,087.3** |
| `c16_point` | A / **B** | 34.09 / **33.97** | 173.9 / **172.8** | 542.6 / **544.0** | 612 / 550 / 739 · **621 / 583 / 698** | 651.3 / **652.2** | 9,742.5 / **9,735.3** |
| `c128_point` | A / **B** | 36.74 / **32.87** | 1,088.1 / **697.4** | 1,446.3 / **1,386.8** | 1,646 / 1,606 / 1,738 · **1,726 / 1,722 / 1,790** | 910.5 / **1,233.9** | 9,099.1 / **8,696.7** |
| `c512_point` | A / **B** | 37.35 / **33.47** | 4,222.9 / **2,466.5** | 5,560.6 / **4,882.7** | 5,770 / 4,979 / 7,524 · **5,682 / 5,643 / 5,868** | 913.3 / **1,312.8** | 9,158.8 / **8,504.6** |
| `batch64` | A / **B** | 4.60 / **4.59** | 778.8 / **780.6** | 1,093.8 / **1,081.6** | 1,216 / 1,197 / 1,273 · **1,208 / 1,181 / 1,274** | 914.5 / **916.3** | 1,145.9 / **1,146.6** |
| `mixed` | A / **B** | 15.93 / **15.91** | 263.8 / **269.8** | 553.5 / **548.0** | 734 / 738 / 783 · **751 / 714 / 868** | 588.6 / **576.0** | 4,445.2 / **4,389.3** |
| `rotation_c256` | A / **B** | 36.66 / **32.53** | 2,097.7 / **1,221.0** | 2,528.2 / **2,426.7** | 2,792 / 2,773 / 2,975 · **2,904 / 2,838 / 3,116** | 905.1 / **1,278.8** | 9,097.0 / **8,579.4** |

> **Device NVMe metric note**: `bytes_written = disk_delta["sectors_written"] * 512` is collected from device-level `/proc/diskstats` over process `wall_s`, so `Device NVMe MiB/s` and `Bytes/op` include filesystem metadata/journal writes and are not strictly process-only I/O. (CSV column names remain unchanged to preserve exact `--recompute` parity.)
>
> **Note on `c1_point`**: Paired rep TPS deltas are **−16.77%**, **−12.84%**, and **+6.61%** (mean −8.37%), with mean P50 **+13.2%** (`96.1 → 108.8 µs`), mean CPU/put **+7.8%** (`61.95 → 66.76 µs`), and flat/slightly better mean P99 (`216.0 → 215.4 µs`) and P99.9 (`357 → 346 µs`). With only 3 reps, this neither proves random jitter nor confirms a systematic `W=512` regression; it does not warrant rolling back `W=512`.
>
> **Note on `rotation_c256`**: Configured with `--target-sst-size 8388608` (8 MiB), `--memtable-limit 2`, and `128,000 × 1 KiB` values (~128 MiB logical value payload, ~16 expected memtable/WAL rotations per run). Formal `--no-default-features` `result.json` / `run-metadata.json` outputs do not record an explicit rotation counter.

## Zero-Env Diagnostic Config Proof

Run `043-diag-c128_point-r1-arm_b` executed with **no `TOYKV_*` environment variables** (`result.json` fields):

| Field | Observed Value |
| --- | --- |
| `result.ops_per_sec` | `177,108.12` |
| `params.v8_max_inflight_tickets` | **`512`** |
| `params.v8_native_prep_permits` | **`4`** (`P=4`) |
| `params.v8_data_backend` / `v8_native_direct_tokio_point` | **`"worker"`** / **`true`** |
| `wal_io_end.sliding_extent_preparation.mode` | **`"sliding-point-lookahead"`** (`PointOnlyLookahead`) |
| `wal_io_end.worker_durability_enabled` | **`true`** |
| `wal_io_end.worker_durability_state_mode` | **`"worker_local"`** |
| `wal_io_end.worker_coalesce_mode` | **`"short"`** |
| `wal_io_end.worker_coordinator_retry_mode` / `retry_us` | **`"event_driven"`** / **`5`** |
| `wal_io_end.worker_data_writev_max_iovecs` | **`16`** (`writev_sqe_count`: `16,386`, `buffers_coalesced`: `122,637`) |
| `wal_io_end.worker_durability_ready_drain_cap_hits` | `5,224` (`ready_data_groups_drained`: `0`) |
| `wal_io_end.worker_fsync_mode` / `fsync_sqe_count` | **`"io_uring"`** / `3,671` |

## Acceptance Summary & Frozen Production Defaults

The merged zero-env production defaults reproduce and slightly exceed the PR #810 confirmation results:

- **`c128_point`**: **+51.14%** TPS (`120.3K → 181.8K`), CPU/put −10.5%, RSS −9.66 MiB
- **`c512_point`**: **+70.03%** TPS (`120.4K → 204.7K`), CPU/put −10.4%, RSS −71.26 MiB
  - *Tail-latency caveat*: while mean P99.9 slightly improved (`5,770 → 5,682 µs`), the 3-rep **median P99.9 increased +13.3%** (`4,979 → 5,643 µs`) as a potential trade-off of higher concurrency.
- **`rotation_c256`**: **+72.07%** TPS (`120.8K → 207.9K`), CPU/put −11.3%, RSS −14.73 MiB
- **`batch64`**: **+0.00%** TPS (`1,276.7K → 1,276.8K KV/s`), `bytes_per_op` `1,145.9 → 1,146.6 B/op` (no write amplification)
- **`mixed`**: **−1.05%** TPS (`159.5K → 157.8K`), `bytes_per_op` −1.3%, RSS +0.22 MiB
- **`c16_point`**: **+0.34%** TPS (`80.2K → 80.5K`), P99 `542.6 → 544.0 µs`, RSS +0.38 MiB

**Frozen Native Async defaults (parameter tuning closed):**

| Parameter | Value | Scope |
| --- | --- | --- |
| Durability mode | `NativeAsync` (`WorkerLocal`, `Short`, `EventDriven` 5 µs retry) | Eligible V8 Parallel WAL |
| `max_inflight_tickets` (`W`) | **`512`** | Native Async (`Caller`/Legacy retain `32`) |
| `native_prep_permits` (`P`) | **`4`** | Native Async |
| Extent preparation | **`PointOnlyLookahead`** | Native Async |
| `data_writev_max_iovecs` | **`16`** | `io_uring` + Worker Durability |
| `durability_ready_data_drain_cap` | **`Some(0)`** | `io_uring` + Worker Durability |

Next stage: **4 KiB WAL Page Packing** code-level design and RFC to reduce small-record physical write amplification (~8.5 KiB/op whole-process writes on 1 KiB point puts).

## Integrity & Cleanup Verification

- Archive: `final-accept-w512-z3-results.tar.gz` (SHA-256 `50d170f0a4884cfe19a2adb4f6800ad5df082a91934c99e4c27dc65a8197e778`, verified `OK` locally)
- `summary.json`: `complete: true`, `planned_runs: 43`, `completed_runs: 43`
- `remote-exit.json`: `failed: false`, `runs_started: 43`, `diagnostics_skipped_for_budget: false`, `error: null`
- `builds.json`: formal binary SHA-256 `3560536d880ef7233e747ff3059af6e1262db67defd069f05cd382f7dd06c2a5` (build `51.31s`), diagnostic binary SHA-256 `7b11ff8e5b2341becbbbbe4bdd4f7c9be486e47bd00360eff8c8caebabf0634a` (build `43.46s`)
- `python3 scripts/run_final_accept_w512_z3.py --recompute <extracted_dir> <out_dir>`: `43/43`, exact diff `0` on `runs.csv` and `summary.json`
- Every planned run directory (`43/43`) verified to contain `result.json` and `run-metadata.json` with exit code `0`
- All 5 temporary GCP resources destroyed via `terraform destroy` and verified `[]` across all 6 `gcloud` resource types (`instances`, `disks`, `firewall-rules`, `networks`, `subnets`, `routes`).
