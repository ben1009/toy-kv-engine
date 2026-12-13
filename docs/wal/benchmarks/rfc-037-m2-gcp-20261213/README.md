# RFC 037 M2 4 KiB and Unwritten-Extent Benchmark Report on GCP (`2026-12-13`)

> [!IMPORTANT]
> **Headline result**: Across all **9 `(workload, qd)` cells** (`init_4k`, `unw_4k`, `unw_16k` × QD 1/2/4, 5 paired rounds each = **90 M2 runs**, plus **6 `trace-cmd` runs** = **96 runs total**), Arm C (`io_uring` `Write + RWF_DSYNC`) outperformed Arm B (`io_uring` `Write + Fsync`) in **45/45 paired rounds on durable throughput** (`+78.42%` to `+82.99%` on `init_4k`, `+8.34%` to `+21.03%` on `unw_4k`/`unw_16k`) and **45/45 paired rounds on process CPU/GiB** (`-74.70%` to `-83.57%`), with **zero `io-wq` async dispatches** (`0` `io_uring_queue_async_work`, `0` `io-wq` worker events) on both initialized and unwritten extents.

## 1. Executive Summary & M2 Research Decision

M2 tested the remaining WAL-realism questions left open after [M1b](../rfc-037-m1b-gcp-20261213/README.md): whether `RWF_DSYNC` preserves its `io-wq` bypass and CPU/throughput advantages at **4 KiB** group size and on **unwritten extents** (`fallocate` preallocated, not yet initialized) where `ext4` extent conversion triggers `jbd2` journal commits.

- **M2 research criteria met in all 9/9 cells**:
  - **Throughput (`>= 98%` of Arm B)**: Passed **9/9 cells** (medians `+8.34%` to `+82.99%`, **45/45** paired rounds faster).
  - **Process CPU/GiB (`>= 20%` reduction)**: Passed **9/9 cells** (medians `-74.70%` to `-83.57%`, **45/45** paired rounds lower).
  - **Scheduler CPU/GiB (`host_sched_cpu_seconds_per_gib`)**: Reduced across **9/9 cells** (`-77.37%` to `-82.11%` on `init_4k`; `-29.78%` to `-41.08%` on `unw_4k`/`unw_16k`, where `jbd2` journal commits run in a separate kernel thread).
  - **Durable P99 / P99.9**: Medians improved in **9/9 cells** (`-4.95%` to `-66.60%` on P99; `-3.57%` to `-47.61%` on P99.9), though individual rounds showed occasional tail spikes (`+3.64%` to `+75.07%` max P99 spread; `+795.89%` max P99.9 on `init_4k` QD4 and `+317.71%` on `unw_4k` QD1).
  - **`io-wq` bypass**: Confirmed in **3/3** Arm C `trace-cmd` runs (`0` `io_uring_queue_async_work` and `0` `io-wq` worker events on `init_4k`, `unw_4k`, and `unw_16k`).
  - **Correctness**: `0` readback mismatches, `0` token errors, and `0` I/O errors across all 96 runs.

**Architectural conclusion & scope caveats for RFC 038** (completing the **343-run** RFC 037 standalone mechanism study: `175` M1 + `72` M1b + `96` M2):

- **Hot-path vs. full WAL throughput (`4.46x` caveat)**: `RWF_DSYNC` is ready to serve as the Native Async WAL durability primitive. Comparing `init_4k` (`406.86 MiB/s` at QD4, `1` `jbd2_start_commit`) against `unw_4k` (`91.20 MiB/s` at QD4, `7,953` `jbd2_start_commit`s) shows a **4.46x measured hot-path ratio only**; this benchmark does not measure background pre-zeroing, initialization, or segment-sync cost (CPU, SSD bandwidth, and write amplification), which RFC 038 must include in end-to-end WAL throughput.
- **Standalone per-group `Fsync` vs. real WAL group commit**: Arm B issues one `Fsync` per group, whereas a real WAL amortizes one `Fsync` across multiple `DATA` frames via group commit. Therefore, the `74.70%–83.57%` process CPU reduction cannot be directly extrapolated to real WAL workloads, and RFC 038 must retain the existing group-commit WAL as its performance baseline.

## 2. Environment & Methodology

| Parameter | Value |
| --- | --- |
| Machine type / zone | `c4-standard-16-lssd` (16 vCPU, 60 GiB RAM), `us-central1-a` |
| Kernel / OS | Linux `7.0.0-1021-gcp`, Ubuntu 24.04 LTS |
| Storage & filesystem | `/dev/md127` (2-disk RAID0 `nvme0n1` + `nvme1n1`), `ext4` (`rw,noatime,stripe=256`) |
| `kernel.sched_schedstats` | `1` |
| Submit mode | `immediate` (default) |
| M2 matrix | 3 workloads (`init_4k`, `unw_4k`, `unw_16k`) × QD `{1, 2, 4}` × Arms `{B, C}` × 5 paired rounds = **90 runs** (`65,536` measured groups/run: `256 MiB` at 4 KiB, `1024 MiB` at 16 KiB) |
| Kernel diagnostics | `init_4k`, `unw_4k`, `unw_16k` × QD `4` × Arms `{B, C}` = **6 runs** (`16,384` measured groups/run + `64` warmup groups) |
| Data files | [`runs.csv`](runs.csv), [`comparisons.csv`](comparisons.csv), [`traces.csv`](traces.csv) |

### CPU Accounting Views & Caveats

- **`process_cpu_seconds_per_gib`** measures CPU time consumed by the benchmark process itself (user + sys). On `init_4k`, where `jbd2` commits once per run, this closely matches `host_sched_cpu_seconds_per_gib`.
- **`host_sched_cpu_seconds_per_gib`** reads `/proc/schedstat` (field 7 task running time across CPUs; `host_sched_cpu_status = ok` in **90/90** M2 runs) and captures kernel thread runtime such as `jbd2` commits. On unwritten-extent runs (`unw_4k`, `unw_16k`), `jbd2` work shifts CPU cost out of the benchmark process, so `host_sched_cpu_seconds_per_gib` (`-29.78%` to `-41.08%`) is the more conservative view of total host scheduler CPU savings.
- **`host_busy_seconds_per_gib`** (`/proc/stat`, 100 Hz tick granularity) reported `host_stat_below_process = true` in **29/90** M2 runs and is retained in [`runs.csv`](runs.csv) for completeness only, not used for CPU conclusions.

## 3. M2 90-Run Performance & Paired C/B Results

All percentage deltas are **medians of the 5 per-round paired `(C - B) / B` changes**; `[min, max]` shows the 5-round spread and `wins` counts rounds where Arm C beat Arm B.

| Workload | QD | B MiB/s | C MiB/s | C/B MiB/s (`[min, max]`, wins) | B Proc CPU | C Proc CPU | C/B Proc CPU (`[min, max]`, wins) | C/B Sched CPU | C/B P99 (`[min, max]`, wins) | C/B P99.9 (`[min, max]`, wins) |
| --- | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | --- | --- |
| `init_4k` | 1 | 63.02 | 114.25 | **+82.65%** `[+43.59%, +83.20%]` (5/5) | 8.149 | 1.430 | **-82.56%** `[-82.60%, -71.19%]` (5/5) | -82.11% | **-41.70%** `[-53.39%, -20.09%]` (5/5) | **-9.82%** `[-22.58%, +61.93%]` (4/5) |
| `init_4k` | 2 | 120.87 | 221.95 | **+82.99%** `[+62.18%, +86.20%]` (5/5) | 4.971 | 0.992 | **-79.67%** `[-81.02%, -75.48%]` (5/5) | -79.15% | **-65.51%** `[-76.49%, -56.67%]` (5/5) | **-47.61%** `[-58.92%, -15.64%]` (5/5) |
| `init_4k` | 4 | 227.94 | 406.86 | **+78.42%** `[+40.01%, +79.73%]` (5/5) | 3.281 | 0.748 | **-77.41%** `[-77.86%, -74.03%]` (5/5) | -77.37% | **-66.60%** `[-71.65%, +75.07%]` (4/5) | **-31.98%** `[-41.53%, +795.89%]` (4/5) |
| `unw_4k` | 1 | 22.29 | 26.34 | **+19.28%** `[+11.51%, +27.16%]` (5/5) | 7.747 | 1.422 | **-82.15%** `[-82.84%, -81.06%]` (5/5) | -29.78% | **-15.69%** `[-24.51%, +26.24%]` (4/5) | **-3.57%** `[-30.51%, +317.71%]` (3/5) |
| `unw_4k` | 2 | 44.42 | 49.68 | **+11.84%** `[+9.23%, +19.20%]` (5/5) | 7.523 | 1.239 | **-83.57%** `[-83.90%, -83.18%]` (5/5) | -37.38% | **-8.28%** `[-52.81%, +11.40%]` (4/5) | **-17.03%** `[-65.09%, +12.11%]` (4/5) |
| `unw_4k` | 4 | 83.56 | 91.20 | **+8.84%** `[+8.31%, +11.99%]` (5/5) | 6.673 | 1.296 | **-80.41%** `[-80.92%, -80.28%]` (5/5) | -30.00% | **-4.95%** `[-14.76%, +9.69%]` (4/5) | **-11.58%** `[-12.77%, -4.73%]` (5/5) |
| `unw_16k` | 1 | 89.32 | 109.17 | **+21.03%** `[+16.56%, +25.35%]` (5/5) | 2.021 | 0.431 | **-78.94%** `[-79.53%, -78.07%]` (5/5) | -31.93% | **-24.95%** `[-40.29%, -23.97%]` (5/5) | **-29.25%** `[-80.83%, -10.23%]` (5/5) |
| `unw_16k` | 2 | 180.62 | 202.62 | **+12.23%** `[+10.32%, +13.86%]` (5/5) | 2.007 | 0.417 | **-79.22%** `[-79.48%, -77.88%]` (5/5) | -41.08% | **-8.87%** `[-19.14%, +3.64%]` (4/5) | **-14.80%** `[-20.20%, -6.86%]` (5/5) |
| `unw_16k` | 4 | 348.67 | 377.74 | **+8.34%** `[+4.37%, +13.89%]` (5/5) | 1.749 | 0.438 | **-74.70%** `[-75.63%, -74.21%]` (5/5) | -33.69% | **-6.11%** `[-37.10%, +7.32%]` (3/5) | **-22.96%** `[-27.95%, -16.03%]` (5/5) |

> [!NOTE]
> **P99.9 extreme single-round outliers**: While 5-round P99.9 medians improved in all 9 cells, two cells exhibited isolated single-round P99.9 spikes on Arm C: `init_4k` QD4 (`-31.98%` median, `+795.89%` in round 3) and `unw_4k` QD1 (`-3.57%` median, `+317.71%` in round 0).

### Latency Breakdown & Out-of-Order Execution (5-Round Medians, µs)

| Workload | QD | B Durable P50 / P99 | C Durable P50 / P99 | B Write P50 / P99 | C Write P50 / P99 | B Sync P50 / P99 | B / C OOO Ratio | B / C Dev QD |
| --- | ---: | --- | --- | --- | --- | --- | ---: | ---: |
| `init_4k` | 1 | 56.76 / 75.28 | 32.39 / 44.68 | 34.89 / 48.75 | 32.39 / 44.68 | 21.60 / 35.38 | 0.0000 / 0.0000 | 0.50 / 0.79 |
| `init_4k` | 2 | 61.40 / 129.68 | 33.87 / 47.02 | 35.25 / 62.72 | 33.87 / 47.02 | 25.62 / 38.24 | 0.0002 / 0.0001 | 0.87 / 1.51 |
| `init_4k` | 4 | 66.48 / 139.11 | 37.34 / 46.83 | 36.71 / 55.15 | 37.34 / 46.83 | 31.20 / 41.79 | 0.0013 / 0.0022 | 1.59 / 2.87 |
| `unw_4k` | 1 | 170.92 / 330.22 | 143.38 / 300.54 | 46.68 / 87.17 | 143.38 / 300.54 | 124.49 / 252.47 | 0.0000 / 0.0000 | 0.52 / 0.62 |
| `unw_4k` | 2 | 168.70 / 370.20 | 150.11 / 335.10 | 45.75 / 98.45 | 150.11 / 335.10 | 122.70 / 285.81 | 0.4516 / 0.4007 | 0.69 / 0.85 |
| `unw_4k` | 4 | 180.51 / 350.29 | 161.03 / 332.20 | 54.56 / 119.75 | 161.03 / 332.20 | 126.09 / 270.97 | 0.5740 / 0.0986 | 1.03 / 1.40 |
| `unw_16k` | 1 | 163.06 / 367.30 | 137.75 / 276.62 | 44.79 / 108.79 | 137.75 / 276.62 | 117.79 / 289.34 | 0.0000 / 0.0000 | 0.54 / 0.64 |
| `unw_16k` | 2 | 163.86 / 367.85 | 145.16 / 329.02 | 43.39 / 112.52 | 145.16 / 329.02 | 120.19 / 285.64 | 0.4359 / 0.3956 | 0.73 / 0.89 |
| `unw_16k` | 4 | 171.53 / 382.43 | 153.75 / 348.15 | 46.79 / 122.65 | 153.75 / 348.15 | 123.29 / 275.17 | 0.4936 / 0.1848 | 1.22 / 1.46 |

## 4. Kernel Trace Diagnostics (`kdiag`, QD=4, 16,384 Measured + 64 Warmup Groups)

| Run ID | Workload | Arm | MiB/s | Proc CPU/GiB | `io_uring_submit_req` | `io_uring_queue_async_work` | `io-wq` worker events | `ext4_sync_file_enter` | `jbd2_start_commit` | `rwbs` (`WS` / `WSM` / `RS`) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `kdiag-01-init_4k-qd4-b` | `init_4k` | B | 216.52 | 3.3404 | 33,280 | 16,640 | 33,280 | 16,641 | 1 | 33,280 / 2 / 16,640 |
| `kdiag-02-init_4k-qd4-c` | `init_4k` | C | 395.23 | 0.8516 | 16,640 | 0 | 0 | 1 | 1 | 33,280 / 2 / 16,640 |
| `kdiag-03-unw_4k-qd4-b` | `unw_4k` | B | 91.87 | 7.1485 | 33,280 | 16,640 | 33,283 | 16,641 | 6,918 | 16,896 / 13,895 / 16,640 |
| `kdiag-04-unw_4k-qd4-c` | `unw_4k` | C | 102.18 | 1.3639 | 16,640 | 0 | 0 | 1 | 7,953 | 16,896 / 15,969 / 16,640 |
| `kdiag-05-unw_16k-qd4-b` | `unw_16k` | B | 324.16 | 1.7712 | 32,896 | 16,448 | 32,950 | 16,449 | 5,252 | 16,512 / 10,656 / 16,448 |
| `kdiag-06-unw_16k-qd4-c` | `unw_16k` | C | 353.61 | 0.4920 | 16,448 | 0 | 0 | 1 | 8,314 | 16,512 / 16,876 / 16,448 |

### Trace & Power-Loss Evidence Caveats

- On unwritten extents, Arm C increased `jbd2_start_commit` counts (`+58.3%` on `unw_16k`: `8,314` vs `5,252`; `+15.0%` on `unw_4k`: `7,953` vs `6,918`), indicating that independent per-write `RWF_DSYNC` durability can reduce filesystem-level sync coalescing when extent conversion is active.
- `trace-cmd` ring-buffer drop counts were not separately verified; in 4 of 6 runs `block_rq_complete` is slightly below `block_rq_issue` (e.g., `49,178` vs `49,505`).
- In `kdiag-01-init_4k-qd4-b`, `trace-summary.json` recorded 3 malformed-key timestamp lines in `event_counts` (retained in raw JSON, excluded from structured columns in [`traces.csv`](traces.csv)).
- `RS` (`REQ_OP_READ` or `R` / `S` sync) entries in `block_rq_issue` reflect `readback_groups` verification reads after the timed measurement loop; `WS`/`WSM` counts reflect writes and metadata/journal writes during the run.
- Successful CQE completion and readback on GCP local NVMe RAID0 do not by themselves prove physical power-loss durability across arbitrary SSD/controller firmware; they verify kernel `io_uring` submission, `RWF_DSYNC`/`ext4`/`jbd2` dispatch paths, and post-write data visibility.

## 5. Provenance

| Artifact | Value |
| --- | --- |
| Source commit (`main`) | `29ead9c509ec163d269d0e2471e20c44aaf72ecc` |
| `write-perf` binary SHA-256 | `8b84deef0066e1992aceab88b140ae9a00a593900b8655f0225adb09cff56e8e` |
| Raw archive (`rfc037-m2-results.tar.gz`) SHA-256 | `aed4a8098a364acd9159a130718477d89e2f1820aa7ece61174d11455a1be94c` |
| Run completeness | `96/96` runs (`summary.complete = true`, `remote_exit.failed = false`) |
