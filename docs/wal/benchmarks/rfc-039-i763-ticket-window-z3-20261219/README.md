# RFC 039 (#763) Stage 3: GCP Z3 Point Concurrency & Ticket Window Sweep (2026-12-19)

This archive records the Stage 3 GCP Z3 single-SSD benchmark sweep evaluating higher Point write concurrency (`C128`, `C256`, `C512`) paired with expanded V8 inflight ticket windows (`W=128`, `W=256`, `W=512`, enabled in PR #785).

## Environment & Configuration

- **Machine**: GCP `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPU, 1x local NVMe Titanium SSD `/dev/nvme1n1` formatted `ext4` with `-E lazy_itable_init=0,lazy_journal_init=0`, `ext4lazyinit` verified absent)
- **Commit**: `e75148f852cda214fe89557054184594b33bf58b` (PR #785, squash-merged to `main` as `5b57a02f9202d493b690c90728398cdba450e9cf`)
- **WAL / Bench Flags**:
  - `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
  - `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT` unset (exercises default `true` from PR #784; verified `true` in every run's `params`)
  - `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`
  - `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`
  - `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`
  - `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`
  - `writev=8` (default), `--bench wal_async_point`, `--tokio-threads 8`, `--value-size 1024`, `--num 100000`, `--latency-sample-every 10`, `--compaction none`
- **Methodology**: 3 interleaved formal reps (`write-perf-prod`, `--no-default-features`) + 1 diagnostic rep (`write-perf-diag`, `--features bench`) per cell = 24 runs total. Formal metrics below are **3-rep arithmetic means** unless noted as Peak.

## Formal Results (`write-perf-prod`, 3-Rep Arithmetic Mean)

| Cell | Concurrency | Ticket Window | Mean TPS | Peak TPS | P50 (µs) | P99 (µs) | P99.9 (µs) | CPU/put (µs) | Process Write / Bench Time (MiB/s)* | Process Write / Total Time (MiB/s)* | Process B/put* |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c128_w128` | 128 | 128 | 187,895 | 189,651 | 662 | 1,159 | 1,441 | 33.21 | 1,567.2 | 1,196.7 | 8,746 |
| `c128_w256` | 128 | 256 | 186,518 | 188,139 | 667 | 1,169 | 1,388 | 33.27 | 1,555.0 | 1,185.0 | 8,742 |
| `c256_w128` | 256 | 128 | 92,879 | 93,531 | 2,745 | 3,081 | 3,412 | 42.22 | 842.4 | 730.9 | 9,511 |
| `c256_w256` | 256 | 256 | **211,502** | 213,595 | 1,174 | 2,234 | 2,749 | 32.93 | 1,741.8 | 1,297.1 | 8,635 |
| `c512_w256` | 512 | 256 | 93,010 | 94,259 | 5,522 | 5,931 | 6,062 | 42.21 | 845.3 | 733.3 | 9,529 |
| `c512_w512` | 512 | 512 | **236,301** | **238,526** | 2,018 | 4,222 | 4,893 | **31.44** | **1,923.2** | **1,447.8** | **8,534** |

*\*Note on diskstats metrics: `/proc/diskstats` is sampled around the entire `write-perf` child process (including PITR bootstrap before the measured phase and engine shutdown after it), so `Process Write / Bench Time` (`ssd_bw_bench_mibs`) and `Process B/put` (`bytes_per_put`) include whole-process NVMe write volume rather than strictly isolating measured-phase SSD writes. `runs.csv` also records `ssd_bw_elapsed_mibs` (`Process Write / Total Time`) using full child wall-clock `elapsed_s`.*

## Diagnostic Breakdown (`write-perf-diag`, 1 Rep)

| Cell | TPS | Avg KV/Group | Commit Interval (µs) | Frontier (µs) | Fdatasync (µs) | Max Tickets Observed | Max Outst. Write SQE | Max Inflight Groups | OOO Fallbacks | Eventfd Writes | Sync Count |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c128_w128` | 183,759 | 34.92 | 190.0 | 55.2 | 77.6 | 128 | 43 | 115 | 6,982 | 3,344 | 2,864 |
| `c128_w256` | 181,835 | 35.68 | 196.2 | 54.1 | 83.0 | 128 | 16 | 65 | 7,227 | 3,021 | 2,803 |
| `c256_w128` | 87,839 | 8.63 | 98.2 | 33.8 | 33.0 | 128 | 18 | 19 | 446 | 26,823 | 11,594 |
| `c256_w256` | 204,439 | 50.03 | 244.7 | 63.7 | 106.4 | 256 | 36 | 104 | 7,910 | 1,650 | 1,999 |
| `c512_w256` | 85,622 | 8.19 | 95.6 | 33.1 | 31.8 | 256 | 34 | 37 | 512 | 29,902 | 12,212 |
| `c512_w512` | 220,397 | 64.98 | 294.8 | 72.4 | 133.2 | 512 | 62 | 142 | 8,757 | 791 | 1,539 |

## Key Findings

1. **Cleared 200K TPS**: Expanding `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS` alongside concurrency pushes single-SSD Point throughput from **187.9K TPS** (`C128/W128`) to **211.5K TPS** (`C256/W256`) and **236.3K TPS** (`C512/W512`, peak **238.5K TPS**). Group size increases from `34.9` to `65.0` KVs/group, whole-process NVMe write volume divided by measured-phase duration reaches **1,923.2 MiB/s** (**1,447.8 MiB/s** over total child process `elapsed_s`), and CPU/put drops to **31.44 µs**.
2. **Observed `C > W` Overload Degradation (Under Current `P=16` / Admission Order)**: In this sweep, whenever client concurrency exceeded the ticket window (`C256/W128`, `C512/W256`), throughput dropped to **~93K TPS**, `avg_kv_per_group` fell to `8.2–8.6`, and `sync_count` / `eventfd_writes` jumped 4–8×. In the diagnostic JSON for `C256/W128` vs `C256/W256`, event-sampled mean inflight tickets were only `16.35` (vs `119.85`), and `native_preparation_wait_ns` averaged `2,507 µs/put` (vs `0.232 µs/put`). Because `native_write.rs` acquires `v8_native_preparation_permit()` (`P=16`) before `acquire_v8_async_resource_credit()`, tasks waiting on FIFO resource credits can hold preparation permits and starve pipeline refill; this hypothesis will be investigated directly before treating `C > W` degradation as a fixed limit.

## Provenance & Cleanup

- Raw archive SHA-256: `694c2e62396d8b1ae68bd94b1edc579d69e610848e30f95c8ea8005701889178` (`rfc039-i763-ticket-window-z3-results.tar.gz`)
- `summary.json` and `remote-exit.json` record `24/24` completed runs with `0` errors.
- All 5 temporary GCP Terraform resources (`gcp-z3window-*`) were destroyed immediately after archive download and verified `[]` across `instances`, `disks`, `firewall-rules`, `networks`, and `subnets`.
