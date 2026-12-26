# Z3 Single-SSD 5-Arm In-Flight-Aware `writev` Coalescing Sweep (PR #878)

Same-host 45-run sweep on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`) evaluating the opt-in in-flight-aware bounded `IoWorker` `writev` coalescing policy merged in PR #878 (`a85f5944`):

- **Arm A (`0 / 0 µs`)**: Default disabled baseline (`TOYKV_WAL_V8_DATA_WRITEV_COALESCE_TARGET=0`, `MAX_WAIT_US=0`).
- **Arm B (`4 / 5 µs`)**: `TARGET=4`, `MAX_WAIT_US=5`.
- **Arm C (`4 / 10 µs`)**: `TARGET=4`, `MAX_WAIT_US=10`.
- **Arm D (`8 / 10 µs`)**: `TARGET=8`, `MAX_WAIT_US=10`.
- **Arm E (`8 / 20 µs`)**: `TARGET=8`, `MAX_WAIT_US=20`.

Every run reports `v8_header_flags = 1`, `v8_native_prep_permits = 4`, and verified `effective_cpus = [0..15]` (`n = 1` per cell). See [PR #877](../z3-v8-step3-pr876-writev-diag-20261226/README.md) for the preceding 10-run diagnostics capture that motivated PR #878.

## Executive Summary

### 1. Mechanical coalescing worked as designed and validates the PR #877 Fréchet bounds

- **`diag_c512_1k_t12` (`--features bench`)**: `DATA SQEs` drop **`−25.8%` to `−39.6%`** (`44,591 → 26,926–33,081`), `CQEs` drop **`−17.6%` to `−27.2%`** (`66,629 → 48,491–54,927`), mean `frames/SQE` rises from **`3.80` → `5.12–6.24`**, and `len = 1` SQEs collapse from **`18.9%` → `1.5%–2.3%`**.
- **`diag_c512_256b_t12` (`--features bench`)**: `DATA SQEs` drop **`−31.0%` to `−48.1%`** (`66,326 → 34,436–45,756`), `CQEs` drop **`−21.3%` to `−33.4%`** (`93,367 → 62,195–73,447`), mean `frames/SQE` rises from **`1.25` → `1.99–2.67`**, and `len = 1` SQEs collapse from **`79.1%` → `19.8%–22.5%`**.
- Direct joint-condition counters on Arm A fall cleanly inside the PR #877 Fréchet bounds:
  - `diag_c512_1k_t12_a`: `j4 = 53.9%` (Fréchet `34.4%–55.6%`), `j8 = 76.7%` (Fréchet `68.7%–79.4%`; `len < 8` sums `writev_len_1..=7`, excluding `writev_len_8 = 1,765`).
  - `diag_c512_256b_t12_a`: `j4 = 82.4%` (Fréchet `81.9%–83.3%`), `j8 = 82.4%` (Fréchet `82.4%–83.3%`).
- `FlushOrStop` releases were **`0`** across all 10 diagnostic runs, confirming zero shutdown/flush stalls or lost-deadline artifacts.

### 2. Why SQE/CQE halving barely moved Pure WAL throughput (`wal-io-worker` stays pinned at `90%–95%`)

- **Worker CPU stays high, with most time outside existing timers**: Cutting `DATA SQEs` by `26%–48%` and `CQEs` by `18%–33%` only shifts `wal-io-worker` CPU from `94.7%–95.3%` to `94.1%–95.3%` (`diag`) and `92.2%–93.4%` to `90.3%–92.8%` (`rel`). On `2s` diagnostic runs, `worker_deferred_placement_cpu_ns + worker_packed_encode_cpu_ns + worker_deferred_stamp_cpu_ns` accounts for **`569.3–588.6 ms`** (`284.7–294.3 ms/s`, ~`29%` of the `2s` wall clock) on `1 KiB` and **`443.0–461.0 ms`** (`221.5–230.5 ms/s`, ~`22%–23%` of the `2s` wall clock) on `256 B`, leaving roughly **`~65%–70%`** of a core outside those three timers. Because thread CPU sampling (`0.25s–1.85s`) and internal worker timers (`0–2s` measurement window) cover different windows, this split is an approximate estimate; similarly, `90%–95%` `wal-io-worker` CPU is a strong signal rather than proof that throughput is exclusively worker-CPU-limited — confirming and decomposing it requires full `run_worker_loop` CPU profiling / flamegraphs, per-stage timing, and per-op CPU accounting.
- **DATA coalescing did not improve Group Commit / Fsync batching**: Normalizing per 1,000 ops on diagnostic runs shows `writev` coalescing only reduced DATA submission counts, not durability syncs:
  - `1 KiB`: `DATA SQE / 1k ops` drops `91.1 → 55.8` (Arm A → Arm E), while `Fsync / 1k ops` stays `20.72–22.51` (`Arm A: 22.51`, `Arm B: 20.72`, `Arm E: 22.36`) and `Tickets / group` stays `44.51–48.37`.
  - `256 B`: `DATA SQE / 1k ops` drops `122.7 → 65.8` (`−46.4%`, Arm A → Arm E), while `Fsync / 1k ops` rises `25.01 → 26.50` (`+6.0%`, peaking at `27.29` in Arm C) and `Tickets / group` falls `40.06 → 37.80` (`36.71` in Arm C).
- **Configured microsecond caps overshoot due to wakeup floor and worker-loop latency**: Mean elapsed defer duration (`worker_writev_coalesce_wait_ns / defer_starts`) runs **`21.29–37.36 µs`** on `1 KiB` and **`17.86–33.06 µs`** on `256 B` against configured `max_wait_us` caps of `5–20 µs` (`+12.9–20.7 µs` overshoot; highest on `diag_c512_1k_t12_d` at `30.67 − 10 = +20.67 µs`). Note that `worker_writev_coalesce_wait_ns / defer_starts` averages elapsed defer duration across **all** release reasons (`TM`, `DE`, `IFZ`, `NA`), not `DeadlineExpired`-only wait duration. Total elapsed defer duration across the `2s` window reaches **`259.7–785.3 ms`** (`13.0%–39.3%`) on `1 KiB` and **`712.9–1,062.2 ms`** (`35.6%–53.1%`) on `256 B` (overlapping with in-flight I/O and ongoing placement/ticket ingestion, not pure idle sleep).
- **Release `deadline_expired` vs `target_met`**: On `256 B`, **`60.0%–86.5%`** of defers end in `deadline_expired` and **`0.0%–7.7%`** in `target_met`; on `1 KiB`, `target_met` reaches **`45.5%`** (`Arm C`, `4/10 µs`) and falls to **`9.3%–12.8%`** when `target = 8` (`Arms D/E`), while `inflight_zero` climbs to **`30.7%–43.0%`** (device drains faster than 8 frames assemble).
- **Pure WAL release (`n = 1`) is mixed/neutral**:
  - `c512_1k_t12`: Arm B (`4/5 µs`) peaks at **`277,056.6 TPS` (`+1.9%`)**; Arms C/D/E trail Arm A (`−0.9%` to `−4.2%`).
  - `c512_256b_t12`: Arm E (`8/20 µs`) edges out Arm A (`301,618.7` vs `299,211.9`, **`+0.8%`**); Arms B/C/D trail (`−2.0%` to `−2.2%`).
  - `c1024_1k_t12_w1024` & `c16_1k`: Arm A leads on TPS (`271,431.5` and `70,045.7`), though Arms B–E reduce `dev_avg_qd` on every high-concurrency cell (`1.06 → 0.88–0.99` on `c512_1k_t12`, `0.97 → 0.71–0.82` on `c512_256b_t12`).
  - `c1_1k`: Single-run jitter across `7,315.6–8,307.1 TPS` (`+2.0%` to `+13.6%`), where `data_sqe_inflight == 0` bypasses coalescing.

### 3. Rotating PITR (`pitr_c512_1k_512m_t8`, `hard_link`, 10s steady, `n = 1`)

- All four coalescing arms outperform Arm A on TPS, P99, Max, and average device QD, led by **Arm C (`4/10 µs`)**: **`225,627.9 → 230,021.9 TPS` (`+1.9%`)**, P99 **`5.55 → 5.31 ms`**, Max **`58.88 → 46.78 ms`**, and QD **`3.95 → 3.70`**.
- Because this is `n = 1` per cell and Pure WAL gains are within noise/mixed, PR #878 coalescing remains **opt-in / disabled by default** until a higher-leverage `wal-io-worker` CPU reduction is explored (and any future default enablement is backed by `n >= 3` paired PITR runs).

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,676 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`). Note: `z3-highmem-16-highlssd` exposes multiple NVMe partitions and the initial bootstrap created RAID0 `/dev/md127`; before running any benchmark, `md127` was stopped, superblocks were zeroed, and `/dev/nvme1n1` was formatted directly as single-disk ext4 (`rw,noatime`) to match PR #874 and PR #876 apples-to-apples.
- **CPU affinity**: `effective_cpus = [0..15]` verified via `os.sched_getaffinity(0)` on **`45/45`** runs.
- **Source commit** (clean detached checkout, dirty-checkout check enforced by `run_pr878_z3.py`, zero source patches): `a85f59440183e4d92172dc71b511ca29bc77ba6c`
- **Builds** (see `builds.json`):
  - `release` (`--no-default-features`): `sha256=e5177ccefcd62cfb7edbbdbdda1d31530911170c95d91f901f0e2160077a7894` (`53.9s`)
  - `bench` (`--features bench`): `sha256=fd3500e76dbc48981026e105c5683d364a564e7130d8543ca6212c8214a52ad3` (`46.64s`)
- **Runner**: `run_pr878_z3.py` (45 planned / 45 completed runs, `rc = 0`; `runs.csv`, `builds.json`, and `summary.json` are copied verbatim from the verified archive).
- **Verified archive (retained locally off-repo)**: `step3-pr878-z3-results.tar.gz`, `sha256sum = 60d1dffae0bcd1afd2b64e0de0b55d099efcefd34b8faff128ec0d09963dad52` (`complete: true`, `failed: false`, `runs_started: 45`, `45/45` `result.json` + `run-metadata.json` verified `rc = 0`).
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: Release Sweep (`--no-default-features`, 35 runs, `n = 1`)

Pure WAL cells run on a `1 GiB` segment (`2 GiB` target SST, `warmup = 0s`, `measurement = 2s`, `cpu_sample_incomplete = False`). `pitr_c512_1k_512m_t8` runs on a `512 MiB` segment (`512 MiB` target SST, `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`, `warmup = 2s`, `measurement = 10s`); its `bytes/op` is omitted because `/proc/diskstats` spans the `2s` warmup, and `cpu_sample_incomplete = True` because `1–2` `wal-io-worker` threads (`28–40` total threads) exited across segment rotations during sampling.

| Cell | Arm (`target/wait_us`) | TPS (`Δ vs A`) | P50 ms | P99 ms | P99.9 ms | Max ms | `cpu/op` µs | `bytes/op` | BW MiB/s | QD | `wal%` | `tok%` | RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1_1k` | A (`0/0`) | 7,315.6 (+0.0%) | 0.12 | 0.28 | 0.36 | 0.65 | 100.37 | 17,166.83 | 114.48 | 0.50 | 28.07 | 18.71 | 46.5 |
| `c1_1k` | B (`4/5`) | 7,462.2 (+2.0%) | 0.12 | 0.26 | 0.34 | 0.52 | 94.09 | 17,107.58 | 116.39 | 0.52 | 25.57 | 18.09 | 46.7 |
| `c1_1k` | C (`4/10`) | **8,307.1 (+13.6%)** | 0.11 | 0.25 | 0.32 | 0.52 | 90.73 | 17,013.04 | 128.77 | 0.53 | 29.32 | 18.71 | 49.1 |
| `c1_1k` | D (`8/10`) | 7,716.0 (+5.5%) | 0.12 | 0.26 | 0.31 | 0.56 | 93.62 | 17,085.63 | 120.27 | 0.51 | 26.20 | 19.34 | 47.3 |
| `c1_1k` | E (`8/20`) | 7,857.0 (+7.4%) | 0.12 | 0.23 | 0.32 | 0.52 | 95.19 | 17,079.82 | 122.50 | 0.51 | 31.19 | 18.71 | 47.8 |
| `c16_1k` | A (`0/0`) | **70,045.7 (+0.0%)** | 0.20 | 0.49 | 0.65 | 0.71 | 44.56 | 5,567.69 | 345.71 | 1.26 | 60.47 | 182.04 | 203.4 |
| `c16_1k` | B (`4/5`) | 68,003.4 (−2.9%) | 0.21 | 0.50 | 0.68 | 1.35 | 43.81 | 5,624.06 | 339.01 | 1.09 | 58.60 | 171.45 | 197.9 |
| `c16_1k` | C (`4/10`) | 67,787.3 (−3.2%) | 0.21 | 0.49 | 0.63 | 0.84 | 44.06 | 5,654.92 | 339.86 | 1.08 | 58.61 | 175.20 | 197.6 |
| `c16_1k` | D (`8/10`) | 68,139.7 (−2.7%) | 0.21 | 0.50 | 0.64 | 0.84 | 43.85 | 5,630.55 | 340.67 | 1.07 | 57.99 | 173.97 | 198.5 |
| `c16_1k` | E (`8/20`) | 66,515.1 (−5.0%) | 0.22 | 0.52 | 0.69 | 1.53 | 44.17 | 5,645.09 | 333.07 | 1.05 | 57.37 | 170.25 | 194.4 |
| `c512_1k_t8` | A (`0/0`) | 242,422.9 (+0.0%) | 1.99 | 4.43 | 5.48 | 6.69 | 36.63 | 3,285.42 | 633.68 | 1.21 | 89.63 | 676.56 | 653.0 |
| `c512_1k_t8` | B (`4/5`) | 242,587.4 (+0.1%) | 1.98 | 4.50 | 5.75 | 7.39 | 36.54 | 3,323.24 | 638.41 | 1.10 | 89.71 | 675.94 | 655.1 |
| `c512_1k_t8` | C (`4/10`) | **243,108.5 (+0.3%)** | 1.98 | 4.33 | 5.34 | 6.71 | 36.58 | 3,306.30 | 638.76 | 1.09 | 89.75 | 677.48 | 653.9 |
| `c512_1k_t8` | D (`8/10`) | 235,660.6 (−2.8%) | 2.04 | 4.68 | 5.79 | 6.97 | 37.17 | 3,342.33 | 624.81 | 1.04 | 88.51 | 667.57 | 637.7 |
| `c512_1k_t8` | E (`8/20`) | 237,640.4 (−2.0%) | 2.05 | 4.45 | 5.57 | 6.74 | 36.61 | 3,280.00 | 621.38 | 0.98 | 89.10 | 667.31 | 642.5 |
| `c512_1k_t12` | A (`0/0`) | 271,948.3 (+0.0%) | 1.75 | 3.94 | 5.29 | 6.93 | 41.22 | 3,103.63 | 657.79 | 1.06 | 92.17 | 901.17 | 724.3 |
| `c512_1k_t12` | B (`4/5`) | **277,056.6 (+1.9%)** | 1.72 | 3.90 | 5.30 | 7.84 | 40.19 | 3,113.50 | 671.66 | 0.97 | 91.57 | 895.11 | 736.6 |
| `c512_1k_t12` | C (`4/10`) | 267,805.2 (−1.5%) | 1.75 | 4.29 | 6.08 | 9.57 | 41.05 | 3,123.02 | 655.97 | 0.99 | 90.34 | 882.20 | 715.0 |
| `c512_1k_t12` | D (`8/10`) | 269,493.7 (−0.9%) | 1.77 | 3.96 | 5.15 | 6.60 | 40.49 | 3,091.85 | 653.17 | 0.88 | 90.33 | 877.79 | 719.4 |
| `c512_1k_t12` | E (`8/20`) | 260,567.4 (−4.2%) | 1.84 | 3.98 | 5.08 | 8.16 | 41.79 | 3,142.91 | 645.00 | 0.90 | 90.93 | 875.02 | 696.8 |
| `c512_256b_t12` | A (`0/0`) | 299,211.9 (+0.0%) | 1.60 | 3.54 | 4.86 | 8.73 | 36.74 | 1,485.63 | 347.15 | 0.97 | 93.43 | 921.81 | 517.6 |
| `c512_256b_t12` | B (`4/5`) | 292,628.5 (−2.2%) | 1.65 | 3.57 | 4.48 | 6.11 | 37.21 | 1,609.87 | 369.37 | 0.82 | 92.82 | 907.63 | 520.8 |
| `c512_256b_t12` | C (`4/10`) | 292,609.5 (−2.2%) | 1.65 | 3.52 | 4.55 | 6.25 | 37.13 | 1,622.00 | 371.72 | 0.79 | 92.82 | 907.62 | 560.9 |
| `c512_256b_t12` | D (`8/10`) | 293,080.7 (−2.0%) | 1.65 | 3.45 | 4.26 | 5.28 | 36.69 | 1,564.56 | 359.24 | 0.75 | 92.22 | 899.74 | 536.0 |
| `c512_256b_t12` | E (`8/20`) | **301,618.7 (+0.8%)** | 1.60 | 3.38 | 4.63 | 6.28 | 36.18 | 1,518.72 | 357.80 | 0.71 | 92.84 | 916.54 | 548.5 |
| `c1024_1k_t12_w1024` | A (`0/0`) | **271,431.5 (+0.0%)** | 3.57 | 7.00 | 10.22 | 14.87 | 41.14 | 3,082.96 | 652.19 | 1.01 | 92.16 | 906.05 | 747.3 |
| `c1024_1k_t12_w1024` | B (`4/5`) | 267,924.2 (−1.3%) | 3.65 | 6.70 | 9.95 | 12.38 | 41.66 | 3,130.45 | 656.80 | 0.98 | 92.83 | 899.68 | 744.2 |
| `c1024_1k_t12_w1024` | C (`4/10`) | 262,921.7 (−3.1%) | 3.74 | 6.73 | 9.18 | 13.65 | 42.14 | 3,154.85 | 645.78 | 0.97 | 92.79 | 891.80 | 730.6 |
| `c1024_1k_t12_w1024` | D (`8/10`) | 267,170.4 (−1.6%) | 3.63 | 7.31 | 9.74 | 12.07 | 41.11 | 3,092.31 | 643.81 | 0.88 | 91.57 | 893.94 | 740.9 |
| `c1024_1k_t12_w1024` | E (`8/20`) | 270,102.8 (−0.5%) | 3.61 | 6.68 | 8.41 | 10.46 | 41.07 | 3,090.08 | 650.95 | 0.87 | 90.96 | 896.48 | 739.2 |
| `pitr_c512_1k_512m_t8`\* | A (`0/0`) | 225,627.9 (+0.0%) | 1.99 | 5.55 | 39.03 | 58.88 | 41.43 | — | 837.17 | 3.95 | 30.73 | 677.38 | 1,397.6 |
| `pitr_c512_1k_512m_t8`\* | B (`4/5`) | 229,209.8 (+1.6%) | 1.97 | 5.36 | 39.77 | 55.55 | 41.15 | — | 846.51 | 3.72 | 32.33 | 689.34 | 1,469.3 |
| `pitr_c512_1k_512m_t8`\* | C (`4/10`) | **230,021.9 (+1.9%)** | 1.97 | 5.31 | 39.54 | 46.78 | 41.13 | — | 845.59 | 3.70 | 32.19 | 691.35 | 1,377.7 |
| `pitr_c512_1k_512m_t8`\* | D (`8/10`) | 228,196.2 (+1.1%) | 1.99 | 5.43 | 39.13 | 47.31 | 41.22 | — | 851.50 | 3.69 | 31.79 | 685.37 | 1,408.0 |
| `pitr_c512_1k_512m_t8`\* | E (`8/20`) | 228,000.7 (+1.1%) | 1.98 | 5.36 | 38.66 | 58.69 | 40.70 | — | 845.72 | 3.60 | 31.00 | 673.57 | 1,389.8 |

\*`pitr_c512_1k_512m_t8` `wal%` is understated because `wal-io-worker` respawns across `512 MiB` rotations (`exited_wal_io_worker_count`: A=1, B=2, C=2, D=2, E=1; `cpu_sample_incomplete = True`).

## Suite 2: `IoWorker` Coalescing Diagnostics (`--features bench`, 10 runs, `n = 1`)

> Diagnostic runs (`--features bench`) are reported strictly for internal attribution, not as unprofiled throughput scores. All 10 runs report `wal_io_counter_scope = window_delta`, `cpu_sample_incomplete = False`, `worker_submit_reason_max_bytes = 0`, `worker_submit_reason_poisoned = 0`, `worker_submit_reason_writev_disabled = 0`, and `worker_writev_coalesce_release_flush_or_stop = 0`.

### `diag_c512_1k_t12` (`1 KiB`, `T12`, `W512`, `2s`)

| Arm (`target/wait_us`) | TPS (`Δ`) | `wal%` | DATA SQEs (`Δ`) | `f/SQE` | `len = 1` | CQEs (`Δ`) | QD | `j4` / `j8` | `elig` / `def` | `TM` / `DE` / `IFZ` / `NA` | `avgWait` (tot) | `place` / `enc` / `stamp` ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`0/0`) | 244,597.6 (+0.0%) | 94.7% | 44,591 (+0.0%) | 3.80 | 18.9% | 66,629 (+0.0%) | 1.02 | 53.9% / 76.7% | 0 / 0 | 0 / 0 / 0 / 0 | — | 358.6 / 209.4 / 1.36 |
| B (`4/5`) | 250,973.4 (+2.6%) | 94.7% | 32,857 (−26.3%) | 5.27 | 2.3% | 53,664 (−19.5%) | 0.92 | 23.8% / 69.0% | 21,876 / 12,198 | 29.0% / 63.6% / 6.7% / 80 | 21.29 µs (259.7 ms) | 369.7 / 214.4 / 1.28 |
| C (`4/10`) | 244,040.9 (−0.2%) | 94.1% | 33,081 (−25.8%) | 5.12 | 1.6% | 54,927 (−17.6%) | 0.93 | 18.1% / 71.2% | 26,355 / 13,143 | 45.5% / 45.3% / 8.5% / 91 | 26.67 µs (350.6 ms) | 366.7 / 212.1 / 1.33 |
| D (`8/10`) | 250,165.9 (+2.3%) | 94.1% | 30,223 (−32.2%) | 5.76 | 1.9% | 52,309 (−21.5%) | 0.92 | 18.9% / 47.3% | 48,803 / 23,967 | 9.3% / 59.4% / 30.7% / 155 | 30.67 µs (735.2 ms) | 374.9 / 212.3 / 1.38 |
| E (`8/20`) | 241,053.4 (−1.4%) | 94.1% | 26,926 (−39.6%) | 6.24 | 1.5% | 48,491 (−27.2%) | 0.87 | 11.2% / 34.2% | 46,532 / 21,021 | 12.8% / 43.4% / 43.0% / 181 | 37.36 µs (785.3 ms) | 365.1 / 205.5 / 1.42 |

### `diag_c512_256b_t12` (`256 B`, `T12`, `W512`, `2s`)

| Arm (`target/wait_us`) | TPS (`Δ`) | `wal%` | DATA SQEs (`Δ`) | `f/SQE` | `len = 1` | CQEs (`Δ`) | QD | `j4` / `j8` | `elig` / `def` | `TM` / `DE` / `IFZ` / `NA` | `avgWait` (tot) | `place` / `enc` / `stamp` ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A (`0/0`) | 270,181.6 (+0.0%) | 95.3% | 66,326 (+0.0%) | 1.25 | 79.1% | 93,367 (+0.0%) | 0.96 | 82.4% / 82.4% | 0 / 0 | 0 / 0 / 0 / 0 | — | 336.6 / 105.6 / 0.82 |
| B (`4/5`) | 258,186.3 (−4.4%) | 95.3% | 45,756 (−31.0%) | 1.99 | 19.8% | 73,447 (−21.3%) | 0.85 | 75.8% / 77.1% | 85,393 / 39,914 | 1.3% / 86.5% / 11.0% / 462 | 17.86 µs (712.9 ms) | 338.3 / 112.8 / 1.18 |
| C (`4/10`) | 259,958.9 (−3.8%) | 94.7% | 40,216 (−39.4%) | 2.33 | 19.8% | 68,609 (−26.5%) | 0.81 | 64.2% / 71.2% | 92,209 / 36,516 | 7.7% / 70.2% / 20.7% / 525 | 25.13 µs (917.8 ms) | 346.8 / 113.0 / 1.26 |
| D (`8/10`) | 265,046.6 (−1.9%) | 94.7% | 39,422 (−40.6%) | 2.34 | 19.9% | 67,591 (−27.6%) | 0.79 | 63.3% / 70.4% | 91,947 / 36,136 | 0.0% / 76.3% / 22.2% / 525 | 25.74 µs (930.2 ms) | 347.2 / 112.1 / 1.20 |
| E (`8/20`) | 261,832.9 (−3.1%) | 94.1% | 34,436 (−48.1%) | 2.67 | 22.5% | 62,195 (−33.4%) | 0.76 | 37.8% / 56.5% | 93,959 / 32,131 | 0.0% / 60.0% / 38.5% / 460 | 33.06 µs (1,062.2 ms) | 339.3 / 111.0 / 0.98 |

Column legend: `TM` = `release_target_met`, `DE` = `release_deadline_expired`, `IFZ` = `release_inflight_zero`, `NA` = `release_no_admitted` (raw count). For `diag_c512_256b_t12_d` and `_e`, `TM + DE + IFZ + NA` exceeds `defer_starts` by `1` (window-delta boundary edge where a defer started before `wal_io_start` released inside the window). `place` = `worker_deferred_placement_cpu_ns`, `enc` = `worker_packed_encode_cpu_ns`, `stamp` = `worker_deferred_stamp_cpu_ns`.

## Conclusions & Next Steps

1. **Keep `writev` coalescing opt-in / disabled by default.** Although it cuts `DATA SQEs` by `26%–48%`, `CQEs` by `18%–33%`, and `len = 1` submits sharply (and lifted `pitr_c512_1k_512m_t8` by `+1.1%` to `+1.9%` in this `n = 1` sweep), Pure WAL throughput stays flat to slightly negative while `wal-io-worker` remains at `90%–95%` CPU (a strong signal worth profiling directly, though not yet proof of exclusive worker-CPU saturation).
2. **P0 — Profile the unattributed `~65%–70%` of `wal-io-worker` CPU alongside `place + enc`.** On `2s` diagnostic runs, `place + enc + stamp` accounts for roughly `~22%–29%` of a core (`221–294 ms/s`, comparing `0–2s` internal timers against `0.25s–1.85s` thread CPU sampling). Decompose the full `run_worker_loop` (via flamegraphs, per-stage timing, and per-op CPU accounting covering deferred queue, placement, packing, `WriteGroup`, SQE staging, `io_uring` submit/reap, completion, durability, retirement, and wakeup) before further `writev` timer tuning.
3. **P1 — Analyze Durability / Group Commit batching separately.** Because `writev` coalescing reduced `DATA SQE / 1k ops` (`−46.4%` on `256 B`) without lowering `Fsync / 1k ops` (`+6.0%` on `256 B`, flat on `1 KiB`), evaluate durability-layer group commit independently.
4. **P1 — Run an isolated Mixed proactive-lookahead toggle-off A/B (separate PR)** as noted in [PR #877](../z3-v8-step3-pr876-writev-diag-20261226/README.md) to attribute the `+66.56%` `bytes/op` jump on `mixed_t16_b4_1k`.
5. **P2 — If revisiting `writev` coalescing for rotating PITR**, run `n >= 3` paired repetitions on `pitr_c512_1k_512m_t8` (`Arm A` vs `Arm C`, `4/10 µs`) after reducing per-ticket `wal-io-worker` CPU overhead.
