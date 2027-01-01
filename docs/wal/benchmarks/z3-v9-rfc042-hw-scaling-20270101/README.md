# RFC 042 Z3 Dual-SSD V9 Hardware Scaling Benchmark

Same-host, uninstrumented Release (`--no-default-features`) experiment on `z3-highmem-16-highlssd` (`us-east1-b`, dual independent NVMe SSDs `ext4 rw,noatime`) answering one question: **can the current multi-lane V9 architecture effectively utilize more CPU cores?**

- **Experiment A (CPU scaling, fixed `4L2W`, `T=10`):** `4` vs `8` vs `16` vCPUs (whole physical-core sibling sets via `taskset`).
- **Experiment B (WAL parallelism scaling, fixed `16 vCPU`, `T=10`):** `2L2W` vs `4L2W` vs `4L4W` (shared baseline: Arm `C`, `16 vCPU / 4L2W`).
- **Matrix:** 5 arms × 2 workloads (`hotpath_2s`, `full_45s`) × 3 cyclic-balanced rounds = **30 runs** (no `bench` instrumentation).

Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count = 1`) remain **unchanged**.

## Executive Verdict: Should We Scale Up to 32 vCPUs / More SSDs?

**YES — keep `4L2W` as the baseline when scaling up; treat `4L4W` regression as specific to this `16 vCPU / 2 SSD / T=10 / C=1024` setup.**

1. **CPU scaling from `4 -> 8 -> 16` vCPU is still climbing strongly on both workloads:**
   - `hotpath_2s` (`compaction=none`, `ssd0`): `179,240` -> `277,063` (**1.55x**) -> **`399,517 TPS`** (**1.44x** from 8->16; **2.23x** from 4->16).
   - `full_45s` (`compaction=leveled`, `ssd1`): `135,789` -> `206,131` (**1.52x**) -> **`293,458 TPS`** (**1.42x** from 8->16; **2.16x** from 4->16).
   - At `16 vCPU`, estimated CPU utilization is `66.1%` (`10.58 / 16` cores) on `hotpath_2s` and `73.8%` (`11.81 / 16` cores) on `full_45s` — **still delivering +42–44% throughput gain when doubling 8->16 vCPUs**. However, estimated per-op `tokio` CPU rises steadily from `18.47 -> 22.84 -> 27.79 us/op` on `full_45s` (`+50.5%`), showing sub-linear efficiency (`71%` step efficiency 8->16) that warrants watching on 32 vCPUs.
   - Note: `bg_lsm` (`kv-background-runtime` + `memtable-drop`) consumed only **`1.04 us/op` (`2.6%` of total CPU)** on `full_45s` at 16 vCPU (`0.57 us/op` on `2L2W`).
2. **In this `16 vCPU / 2 SSD / T=10 / C=1024` test, `4L4W` regressed vs `4L2W`:**
   - Shared-worker `4L2W` beats `2L2W` by **`+3.63%`** (`293,458` vs `283,172 TPS`) on `full_45s` (`+4.12%` on `hotpath_2s`) and lowers P99 (`8.07` vs `8.56 ms`), P99.9 (`26.12` vs `57.64 ms`), and Max (`95.09` vs `148.44 ms`). Note that `2L2W` (which also has `workers == lanes`) performed within `3.6–4.1%` of `4L2W`.
   - Under these hardware and workload parameters, `4L4W` dropped **`−10.91%`** vs `4L2W` (`261,446 TPS` on `full_45s`, `−8.38%` on `hotpath_2s`), raised estimated `worker` CPU by **`+52.1%`** (`5.15 -> 7.83 us/op`), and increased estimated device write amplification by **`+13.6%`** (`6.55 -> 7.44` on `full_45s`; `3.74 -> 4.36` on `hotpath_2s`). Smaller per-worker batches / I/O fragmentation are a **hypothesis** for this regression, not verified here because WAL runtime counters are disabled in uninstrumented Release builds.

**Decision:** Moving to a **32-vCPU / multi-SSD** machine is justified **with `T` scaled beyond 10** (e.g., testing `T=10 / 16 / 24` and re-evaluating both `4L2W` and `4L4W` alongside a same-host `16 vCPU` control — this round does not rule out `4L4W` or equal-worker layouts benefiting on larger machines). Also track `tokio` per-op CPU growth (`+50.5%` from 4->16 vCPU) to spot shared-lock, atomic, cache-line, or scheduling overhead as core count grows.

## Environment & Provenance

- **Base commit:** `54aa82280c51680a8a034da9c5b4d693100a602e` (`main`, post-PR #1000)
- **Executed benchmark patch (matches `builds.json` / `summary.json` in archive):** SHA-256 `1326dcd815288bf69abea2d50b50cbfc5f26aad4da6bf8d6f2fb50ee098be4f4`
- **Checked-in post-review hardened patch:** [`v9-conc-sweep-cli.patch`](v9-conc-sweep-cli.patch) (SHA-256 `b88b1bd279d2ac7cc68254e253cb9b575e1f3a216c7c211d4111b7bcee4fefc9`; post-experiment review hardening fixed external `--pitr-repository` cleanup on rejection and V9 diagnostic CLI validation — plus runner hardening in [`run_z3_v9_hw_scale.py`](run_z3_v9_hw_scale.py) — without altering the recorded 30-run results)
- **Verified raw archive:** [`z3-v9-hw-scale.tgz`](z3-v9-hw-scale.tgz) ([`z3-v9-hw-scale.tgz.sha256`](z3-v9-hw-scale.tgz.sha256): `198a3b0209e3d80618e26095ab3bb7b23c6dc9efc6e907e7e3ed76826bb8ca34`)
- **Machine:** `z3-highmem-16-highlssd` (`us-east1-b`), `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, kernel `7.0.0-1022-gcp`, `rustc 1.101.0 (4fe83d837 2026-12-22)`
- **Physical core topology (`thread_siblings_list`):** `[[0,8], [1,9], [2,10], [3,11], [4,12], [5,13], [6,14], [7,15]]`
  - `4 vCPU`: `[0, 1, 8, 9]` (2 physical cores)
  - `8 vCPU`: `[0, 1, 2, 3, 8, 9, 10, 11]` (4 physical cores)
  - `16 vCPU`: `[0..15]` (8 physical cores)
  - All 30/30 runs verified `/proc/<pid>/status` `Cpus_allowed_list` matched the exact pinned set.
- **Storage:** Dual independent NVMe Local SSDs formatted `ext4 rw,noatime` (`/dev/nvme0n1` `st_dev=66310` at `/mnt/ssd0`, `/dev/nvme2n1` `st_dev=66309` at `/mnt/ssd1`; no RAID)
- **Upfront `fio` baseline** ([`fio_summary.json`](fio_summary.json), `PASSED`, bw diff `0.92%`):
  - `ssd0`: `1,281.45 MiB/s`, `82,013.0 IOPS`, `fdatasync_mean = 16.29 us` (`p99 = 118.27 us`)
  - `ssd1`: `1,293.29 MiB/s`, `82,770.2 IOPS`, `fdatasync_mean = 15.25 us` (`p99 = 121.34 us`)
- **Fixed workload parameters (matching PR #1000):** V9, `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=2`, H4 off, `T=10`, `P=4`, `C=1024`, `1 KiB` values, `1 GiB`/lane segment, `2 GiB` target SST, `memtable_limit=8`, `20 GiB` spool.
- **Note on V9 format reporting:** These runs executed on `54aa8228` before the separate V9 active WAL format reporting fix PR (`#1001`) merged; `write-perf` detects active V9 via `status.archive_telemetry.is_some()`.
- **Measurement-window note:** Total `CPU (us/op)` (`process_cpu_us_per_op`) is computed by `write-perf` over the full measurement window (`getrusage` divided by full `ops`). Thread-group `us/op` (`worker`, `tokio`, `v9_arch`, `bg_lsm`, `other`), `Busy Cores`, and SSD `Read`/`Write` + `Device WA` are **interior-window rate estimates** sampled inside a sub-window to exclude warmup/drain edges (`hotpath_2s`: `1.501–1.554 s`, mean `1.525 s` of `2 s`; `full_45s`: `44.015–44.101 s`, mean `44.045 s` of `45 s`) and normalized by full-window `TPS`. Columns using this sub-window estimate are marked `Est.` below.

## Phase 1: `hotpath_2s` (0 s + 2 s, `compaction=none`, archive on `ssd0`, 3-round mean)

| Arm | vCPU | Config | TPS | CPU (`us/op`) | Est. Busy Cores (`% of avail`) | P50 (`ms`) | P99 (`ms`) | P99.9 (`ms`) | Max (`ms`) | Est. `worker` (`us/op`) | Est. `tokio` (`us/op`) | Est. `other` (`us/op`) | Est. Write (`MiB/s`) | Est. Device WA |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 4 | `4L2W` | 179,240 | 21.31 | 3.82 (`95.5%`) | 5.61 | 8.89 | 10.60 | 12.29 | 4.70 | 15.91 | 0.25 | 666.9 | 3.73 |
| B | 8 | `4L2W` | 277,063 | 25.57 | 7.09 (`88.6%`) | 3.60 | 5.86 | 6.88 | 8.04 | 4.94 | 19.78 | 0.52 | 1,034.5 | 3.75 |
| **C** | **16** | **`4L2W`** | **399,517** | 26.53 | 10.58 (`66.1%`) | **2.47** | **4.50** | **6.20** | **8.26** | 4.49 | 21.17 | 0.56 | 1,487.2 | 3.74 |
| D | 16 | `2L2W` | 383,692 | 27.16 | 10.38 (`64.9%`) | 2.55 | 4.64 | 7.62 | 9.36 | **4.46** | 21.71 | 0.49 | 1,347.5 | **3.52** |
| E | 16 | `4L4W` | 366,038 | 30.86 | 11.26 (`70.4%`) | 2.69 | 4.82 | 6.34 | 8.98 | 7.26 | 22.14 | 0.83 | 1,591.3 | 4.36 |

- **Exp A ratios (`hotpath_2s`):** `8/4 = 1.5458x`, `16/8 = 1.4420x`, `16/4 = 2.2289x`.
- **Exp B ratios (`hotpath_2s`):** `4L2W/2L2W = 1.0412x`, `4L4W/4L2W = 0.9162x`, `4L4W/2L2W = 0.9540x`.
- No rotations occurred in the 2 s window (`v9_archive = 0.00 us/op`, `bg_lsm = 0.00 us/op`, `agg_read = 0.0 MiB/s`).

## Phase 2: `full_45s` (3 s + 45 s, `compaction=leveled`, archive on `ssd1`, 3-round mean)

| Arm | vCPU | Config | TPS | CPU (`us/op`) | Est. Busy Cores (`% of avail`) | P50 (`ms`) | P99 (`ms`) | P99.9 (`ms`) | Max (`ms`) | Est. `worker` (`us/op`) | Est. `tokio` (`us/op`) | Est. `v9_arch` (`us/op`) | Est. `bg_lsm` (`us/op`) | Est. `other` (`us/op`) | Est. Read / Write (`MiB/s`) | Est. Device WA |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 4 | `4L2W` | 135,789 | 28.36 | 3.85 (`96.3%`) | 6.78 | 18.27 | 25.31 | 38.85 | 4.45 | 18.47 | 4.21 | 0.51 | 0.52 | 174.8 / 763.0 | 5.64 |
| B | 8 | `4L2W` | 206,131 | 35.23 | 7.26 (`90.8%`) | 4.60 | 10.44 | 13.69 | 28.52 | 5.10 | 22.84 | 5.41 | 1.06 | 0.56 | 347.7 / 1,267.5 | 6.17 |
| **C** | **16** | **`4L2W`** | **293,458** | 40.25 | 11.81 (`73.8%`) | 3.10 | **8.07** | **26.12** | **95.09** | 5.15 | 27.79 | 5.33 | 1.04 | 0.48 | 503.1 / 1,915.0 | 6.55 |
| D | 16 | `2L2W` | 283,172 | **39.58** | 11.20 (`70.0%`) | **3.06** | 8.56 | 57.64 | 148.44 | **5.01** | **27.66** | 5.39 | **0.57** | **0.39** | 490.8 / 1,804.3 | **6.39** |
| E | 16 | `4L4W` | 261,446 | 44.79 | 11.71 (`73.2%`) | 3.50 | 8.73 | 40.30 | 97.09 | 7.83 | 28.60 | 5.96 | 1.04 | 0.60 | 518.5 / 1,938.6 | 7.44 |

- **Exp A ratios (`full_45s`):** `8/4 = 1.5180x`, `16/8 = 1.4236x`, `16/4 = 2.1611x`.
- **Exp B ratios (`full_45s`):** `4L2W/2L2W = 1.0363x`, `4L4W/4L2W = 0.8909x`, `4L4W/2L2W = 0.9233x`.
- **Archive backlog across `full_45s`:** Every run completed cleanly with `0` spool overflows:
  - `A_4vcpu_4L2W`: `2` gens archived, `0–1` pending, end lag `3,847–3,884 MiB`.
  - `B_8vcpu_4L2W`: `4` gens archived, `0` pending, end lag `2,666–2,776 MiB`.
  - `C_16vcpu_4L2W`: `6` gens archived, `1` pending, end lag `3,977–4,378 MiB`.
  - `D_16vcpu_2L2W`: `10–11` gens archived (smaller `2 GiB` gens), `0–1` pending, end lag `3,183–3,460 MiB`.
  - `E_16vcpu_4L4W`: `6` gens archived, `1` pending, end lag `4,135–4,376 MiB`.

## Key Observations

1. **Strong CPU headroom remains beyond 8 vCPUs:** Both `hotpath_2s` (`+44.2%`) and `full_45s` (`+42.4%`) scaled well from 8 to 16 vCPUs with only `66.1%` / `73.8%` of 16 cores busy. Note that `T=10` Tokio workers + `2` WAL workers + `3` archive threads (`1` main + `2` scoped workers) already saturate `~12` active threads during full-pipeline operation.
2. **Rising per-op `tokio` CPU is the main scaling tax:** `tokio` CPU/op increased from `15.91 -> 21.17 us/op` (`+33.1%`) on `hotpath_2s` and `18.47 -> 27.79 us/op` (`+50.5%`) on `full_45s` across `4 -> 16` vCPUs, explaining why `2.16x–2.23x` TPS required `~2.77x–3.07x` busy CPU. (Expected contributors include spin/contention, cross-core cache traffic across 8 cores, and deeper compaction/flush work at higher write rates.)
3. **In this `16 vCPU / 2 SSD / T=10 / C=1024` setup, `4L2W` outperformed `4L4W`:** Doubling workers from 2 to 4 on 4 lanes caused estimated `worker` CPU/op to jump `+61.7%` on `hotpath_2s` (`4.49 -> 7.26 us/op`) and `+52.1%` on `full_45s` (`5.15 -> 7.83 us/op`), while estimated Device WA jumped `+16.6%` (`3.74 -> 4.36`) and `+13.6%` (`6.55 -> 7.44`). Smaller per-worker batches are a **hypothesis** for this regression; confirming the mechanism requires separate instrumented diagnostics (WAL runtime counters are unavailable in uninstrumented Release builds), and this single-configuration result does not rule out `4L4W` helping on larger hosts or higher concurrency.

## Artifacts

- [`summary.json`](summary.json), [`remote-exit.json`](remote-exit.json), [`host-metadata.json`](host-metadata.json), [`fio_summary.json`](fio_summary.json), [`builds.json`](builds.json), [`plan.json`](plan.json)
- [`runs.csv`](runs.csv), [`thread_telemetry.csv`](thread_telemetry.csv)
- [`run_z3_v9_hw_scale.py`](run_z3_v9_hw_scale.py), [`split_ssds.sh`](split_ssds.sh), [`v9-conc-sweep-cli.patch`](v9-conc-sweep-cli.patch)
- [`z3-v9-hw-scale.tgz`](z3-v9-hw-scale.tgz), [`z3-v9-hw-scale.tgz.sha256`](z3-v9-hw-scale.tgz.sha256)
