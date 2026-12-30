# RFC 041 Z3 Same-Host Cross-Version Regression Acceptance (#959 vs `main`, 2026-12-30)

Same-host, dual independent Local NVMe SSD regression acceptance comparing historical **#959** (`8b41eccf` + `shared-worker-waitfix.patch`) directly against latest **`main`** (`32c4419c`, post-#971) across **8 arms × 3 phases (184 runs + 2 `fio` baseline checks)** on a verified **`z3-highmem-16-highlssd`** host in **`us-east1-b`**. No engine or WAL optimizations were introduced.

## Executive Summary — Four Questions Answered

1. **Can the historical ~420k TPS be reproduced?**
   - **Mostly, with the remaining 2.3%–5.0% gap consistent with host-performance differences:** Historical `#959` reproduced at `A (2L_2W)`: **`389,494.8`** mean / **`390,031.0`** med (`-4.98%` vs `#959`'s `409,891.5`), `B (4L_2W_FIX)`: **`398,926.7`** mean (`-3.43%` vs `413,099.1`), and `C (4L_2W_H4_FIX)`: **`407,482.0`** mean (`-2.26%` vs `416,918.6`). This Z3 host passed the `fio` gate (`1,053.17 / 1,131.94 MiB/s`, `fdatasync 23.40 / 19.98 µs`) but measured ~15% lower `fio` write bandwidth and ~40% higher `fdatasync` latency than the `#959` Z3 host (`1,256.61 / 1,338.62 MiB/s`, `17.12 / 12.98 µs`); these results do not quantify what fraction of the 2.3%–5.0% gap comes from `fio` variance alone.
   - **Crucially, `main` matched `#959` on the same Z3 machine.** The ~215k TPS seen in PRs #962–#971 is consistent with running on `c4-standard-16-lssd` (~184 MiB/s, ~238 µs `fdatasync`) rather than a regression on Z3 (note: this suite did not re-run historical `#959` vs `main` on C4, so a C4-specific software difference is not separately ruled out).
2. **Did #960 / #961 productionization introduce any regression?**
   - **NO — all three cross-version comparisons pass every gate (`<= 3%` TPS drop, `<= 5%` CPU/op growth, `<= 10%` P99 regression):**
     - `D vs A` (`main 2L_2W` vs `#959 2L_2W`): TPS med **`+0.42%`** (`4/6`), ProcCPU **`-0.78%`**, WorkerCPU **`+0.34%`**, P99 **`+1.12%`**.
     - `E vs B` (`main 4L_2W` vs `#959 4L_2W_FIX`): TPS med **`+0.20%`** (`4/6`), ProcCPU **`-0.41%`**, WorkerCPU **`-0.20%`**, P99 **`-0.42%`**.
     - `F vs C` (`main 4L_2W_H4` vs `#959 4L_2W_H4_FIX`): TPS med **`-0.94%`** (`1/6`), ProcCPU **`+0.78%`**, WorkerCPU **`+0.30%`**, P99 **`+2.66%`**.
3. **How does latest Adaptive H4 perform on real Z3?**
   - At `C=1024`: `G (12/4, 0 µs)` is the **fastest `main` arm** at **`407,081.4`** mean TPS (`+0.66%` vs static `F`, `5/6`; `+2.30%` vs `E`, `6/6`). `H (12/4, 50 µs)` drops slightly to **`402,674.5`** (`-1.18%` vs `G`, `0/6`).
   - At `C=32..128`: **Adaptive H4 regresses severely on Z3** — `G` and `H` lose **`-19.2% / -20.0%` at `C=32`**, **`-27.2% / -27.7%` at `C=64`**, and **`-12.9% / -13.4%` at `C=128`** relative to `E (4L_2W off)`, because Z3's `fdatasync` (~20–23 µs) is ~11× faster than C4's (~238 µs), making a 100 µs placement hold + 200 µs worker coalesce dominate write latency.
4. **Do we still need active batching (H4) on fast Z3 SSDs?**
   - **No — not with fixed H4 parameters (`6 tickets / 100 µs / point-target20 / 200 µs`).** On Z3, leaving H4 off (`E` or `D 2L_2W`) wins decisively across `C=1..128` (`D` beats `E` by `+4.7%..+5.3%` at `C=16..128`), and H4 only yields `+1.2%..+2.3%` TPS at `C=512..1024` (while reducing `B/op` by ~14%, `IOPS/op` by ~37%, and `WorkerCPU` by ~5.4%–6.6%).
   - **Strategic conclusion:** H4's massive `+38%..+43%` gain is **specific to slow/high-latency SSDs (C4)**. Do **not** promote current inflight-only Adaptive H4 to default; any future adaptive batching gate must factor in observed device `fdatasync` latency / I/O saturation rather than inflight ticket count alone.

## Acceptance Criteria Scorecard

| Criterion | Threshold | Observed | Status |
| --- | --- | --- | --- |
| Historical `#959` reproduction (`C=1024`) | `>= 390k` TPS | `A`: `389,494.8` mean / `390,031.0` med; `B`: `398,926.7`; `C`: `407,482.0` | **PASS** (B, C; A borderline at mean -0.13%) |
| Cross-version TPS regression (`D/A`, `E/B`, `F/C`) | `<= 3%` drop | `+0.42%`, `+0.20%`, `-0.94%` | **PASS** |
| Cross-version Process CPU/op growth (`D/A`, `E/B`, `F/C`) | `<= 5%` | `-0.78%`, `-0.41%`, `+0.78%` | **PASS** |
| Cross-version P99 regression (`D/A`, `E/B`, `F/C`) | `<= 10%` | `+1.12%`, `-0.42%`, `+2.66%` | **PASS** |
| Adaptive low-C TPS regression vs `E` (`G/H`) | `<= 3%` drop | `C=1`: `-1.17% / -1.83%`; `C=16`: `-1.55% / -2.70%`; **`C=32`: `-19.21% / -20.01%`; `C=64`: `-27.22% / -27.71%`; `C=128`: `-12.91% / -13.43%`** | **PASS at C1/C16; FAIL at C32..C128** |
| Correctness / runtime errors | `0` | `184/184` succeeded (`rc=0`), `10/10` `main` diag closures exact, `0` errors | **PASS** |

## Build, Hardware & Verification Provenance

- **Machine / Zone (guest-metadata verified, no C4 fallback):** `z3-highmem-16-highlssd` in `us-east1-b` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs pinned `0..15`, kernel `7.0.0-1022-gcp`, `x86_64`).
- **Storage:** Independent NVMe Local SSDs (`ext4 rw,noatime`, RAID disabled): `ssd0` = `/dev/nvme1n1` (`st_dev=66310`), `ssd1` = `/dev/nvme2n1` (`st_dev=66309`).
- **Rust toolchain (all 4 builds, via `rust-toolchain`):** `rustc 1.102.0-nightly (75a3786af 2026-11-30)` (note: `host-metadata.json`'s `rustc_version` reflects the home directory's default `rustc 1.101.0 (4fe83d837 2026-12-22)` before entering either repo checkout).
- **Source commits & patches:**
  - Historical `#959`: `8b41eccf7cf82b21a4efc6f942dc3d3f445f3b09` + `shared-worker-waitfix.patch` (SHA-256 `b8bbbf90a355b4aefb3d1b92801c84995e2db50d1ddc491816927d9c3fab5e7e`)
  - Latest `main` (post-#971): `32c4419c5ce3ba0c8e0608c17557341c72951173` + [`main-lane-dirs-cli.patch`](main-lane-dirs-cli.patch) (SHA-256 `00405b7ae804b8edce4a8a05d60349a36b3799c6d5e1babadd6398a7b83c4cdc`, `write-perf.rs` CLI-only for `release_main`) + [`main-lane-io-diag.patch`](main-lane-io-diag.patch) (SHA-256 `c61251e0ddb38e7f89cd527cd063369b79594b9e1946721804515c2625aa270d`, `#[cfg(feature = "bench")]` read-only lane diagnostics for `bench_main` Phase 3 only).
- **Binaries:**
  - `release_959` (`--no-default-features`): SHA-256 `575df91d7068d5a8133167023153619901b2b4fe103e82560fb69f4f23239f5f` (`45.61 s`)
  - `bench_959` (`--no-default-features --features bench`): SHA-256 `e6e25666ef6117f97b029746793388f236385a4da96ae563a2569335bd38261e` (`41.42 s`)
  - `release_main` (`--no-default-features`): SHA-256 `8b6ade874053a0009e204799d2fe05cb21c3d80fab82132c94dc86711490642c` (`44.44 s`)
  - `bench_main` (`--no-default-features --features bench`): SHA-256 `a7a2fe9a25e024166545f12d640f8b589e5643df5dcb11bdf983597851793a22` (`40.91 s`)
- **Local off-repo archive:** `z3-cross-ver-reg.tgz` verified via `sha256sum -c OK` (`6db3ba558957f88395a4c3e9e59e9c759a43d8b09ef934a352e18c1ff438bf92`), `summary.json` `complete=true`, `remote-exit.json` `failed=false` (`184/184`), all `184/184` `{result.json, run-metadata.json}` pairs verified locally before teardown.
- **GCP teardown:** `terraform destroy` destroyed all `5` resources; `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes` matching `toykv-z3-xver` were all verified `absent` via `gcloud`.

## Upfront `fio` Baseline Gate (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5 s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) | Gate |
| --- | ---: | ---: | ---: | ---: | --- |
| `ssd0` (`/dev/nvme1n1`) | 1,053.17 | 67,402.9 | 35.26 / 125.44 | 23.40 / 130.56 | PASS |
| `ssd1` (`/dev/nvme2n1`) | 1,131.94 | 72,444.3 | 34.54 / 125.44 | 19.98 / 120.32 | PASS |

BW asymmetry: **`6.96%`** (threshold `<= 15%`). Compare to `#959` Z3 (`ssd0=1,256.61 MiB/s, 17.12 µs`; `ssd1=1,338.62 MiB/s, 12.98 µs`) and C4 `#971` (`ssd0=184.08 MiB/s, 239.19 µs`; `ssd1=184.64 MiB/s, 236.53 µs`).

## Phase 1 — Historical Reproduction & Cross-Version Comparison (`C=1024`, 6 Rotated Rounds, Release)

| Arm | Label | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | Worker % | Tokio % | P50 / P99 / P99.9 / Max (ms) | `B/op` | IOPS/op | `ru_maxrss` (MiB) | SSD0 / SSD1 Util % | `await` (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- | --- |
| A | `959_2L_2W` | 389,494.8 | 390,031.0 | 26.789 | 4.453 | 173.4% | 841.9% | 2.56 / 4.00 / 4.83 / 6.08 | 3,681.5 | 0.2980 | 950.0 | 73.5% / 73.0% | 0.02 / 0.02 |
| B | `959_4L_2W_FIX` | 398,926.7 | 399,929.0 | 26.495 | 4.527 | 180.6% | 847.3% | 2.47 / 4.31 / 5.08 / 6.64 | 3,862.7 | 0.2933 | 973.5 | 69.8% / 69.1% | 0.02 / 0.02 |
| C | `959_4L_2W_H4_FIX` | 407,482.0 | 407,924.7 | 25.596 | 4.201 | 171.2% | 849.1% | 2.42 / 4.00 / 4.92 / 6.53 | 3,318.3 | 0.1851 | 993.0 | 59.4% / 58.1% | 0.02 / 0.02 |
| D | `main_2L_2W` | 391,502.6 | 391,737.7 | 26.646 | 4.460 | 174.6% | 842.0% | 2.53 / 4.03 / 4.62 / 5.55 | 3,676.6 | 0.2937 | 954.5 | 73.0% / 72.2% | 0.02 / 0.02 |
| E | `main_4L_2W` | 399,112.5 | 397,973.2 | 26.434 | 4.518 | 180.3% | 846.7% | 2.47 / 4.27 / 4.95 / 6.11 | 3,865.7 | 0.2931 | 974.0 | 69.1% / 70.5% | 0.02 / 0.02 |
| F | `main_4L_2W_H4_static` | 403,869.0 | 404,618.3 | 25.779 | 4.214 | 170.2% | 849.3% | 2.44 / 4.13 / 4.80 / 5.90 | 3,319.4 | 0.1859 | 984.9 | 58.1% / 58.3% | 0.02 / 0.02 |
| G | `main_4L_2W_h12_4_0us` | 407,081.4 | 407,719.8 | 25.734 | 4.270 | 173.8% | 851.4% | 2.42 / 4.01 / 4.64 / 5.97 | 3,405.8 | 0.2016 | 992.0 | 59.5% / 61.4% | 0.02 / 0.02 |
| H | `main_4L_2W_h12_4_50us` | 402,674.5 | 402,597.5 | 25.939 | 4.255 | 171.3% | 848.8% | 2.45 / 4.14 / 4.85 / 6.49 | 3,389.7 | 0.1965 | 982.0 | 59.2% / 58.8% | 0.02 / 0.02 |

### Phase 1 Per-Round Paired Deltas

| Comparison | Purpose | TPS (med) | TPS (mean) | Wins | Proc CPU (med) | Worker CPU (med) | P99 (med) | Per-Round TPS % |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | --- |
| `D vs A` | `main` 2L2W vs `#959` 2L2W | `+0.42%` | `+0.52%` | 4/6 | `-0.78%` | `+0.34%` | `+1.12%` | `[0.05, 0.79, 1.72, -0.12, -1.03, 1.7]` |
| `E vs B` | `main` 4L2W vs `#959` 4L2W FIX | `+0.20%` | `+0.05%` | 4/6 | `-0.41%` | `-0.20%` | `-0.42%` | `[0.06, -1.3, 0.96, 0.52, -0.29, 0.34]` |
| `F vs C` | `main` 4L2W H4 vs `#959` 4L2W H4 FIX | `-0.94%` | `-0.88%` | 1/6 | `+0.78%` | `+0.30%` | `+2.66%` | `[0.19, -1.68, -1.2, -0.68, -0.68, -1.26]` |
| `B vs A` | `#959` 4L2W FIX vs 2L2W | `+2.31%` | `+2.43%` | 6/6 | `-1.27%` | `+1.15%` | `+9.52%` | `[0.45, 2.31, 3.96, 1.54, 2.31, 3.99]` |
| `C vs B` | `#959` H4 FIX vs 4L2W FIX | `+2.26%` | `+2.15%` | 6/6 | `-3.42%` | `-6.67%` | `-7.29%` | `[2.61, 2.35, 0.84, 3.06, 2.17, 1.87]` |
| `E vs D` | `main` 4L2W off vs 2L2W | `+2.40%` | `+1.95%` | 6/6 | `-1.22%` | `+1.32%` | `+4.57%` | `[0.45, 0.19, 3.18, 2.19, 3.07, 2.61]` |
| `F vs E` | `main` static H4 vs 4L2W off | `+1.81%` | `+1.20%` | 5/6 | `-2.90%` | `-6.56%` | `-3.67%` | `[2.74, 1.95, -1.32, 1.84, 1.78, 0.24]` |
| `G vs F` | `main` 12/4 0 µs vs static H4 | `+0.66%` | `+0.80%` | 5/6 | `-0.03%` | `+1.01%` | `-2.41%` | `[0.36, -0.09, 2.55, 1.02, 0.95, 0.01]` |
| `H vs G` | `main` 12/4 50 µs vs 12/4 0 µs | `-1.18%` | `-1.08%` | 0/6 | `+0.84%` | `+0.06%` | `+2.62%` | `[-1.13, -1.23, -1.42, -0.67, -1.78, -0.26]` |
| `H vs F` | `main` 12/4 50 µs vs static H4 | `-0.51%` | `-0.29%` | 2/6 | `+0.60%` | `+1.09%` | `+0.94%` | `[-0.77, -1.32, 1.1, 0.34, -0.85, -0.25]` |
| `G vs E` | `main` 12/4 0 µs vs 4L2W off | `+2.30%` | `+2.01%` | 6/6 | `-2.85%` | `-5.39%` | `-6.43%` | `[3.11, 1.86, 1.2, 2.87, 2.74, 0.25]` |
| `H vs E` | `main` 12/4 50 µs vs 4L2W off | `+0.76%` | `+0.90%` | 4/6 | `-1.73%` | `-5.83%` | `-2.55%` | `[1.95, 0.6, -0.24, 2.18, 0.91, -0.01]` |
| `F vs D` | `main` static H4 vs 2L2W | `+3.03%` | `+3.17%` | 6/6 | `-3.00%` | `-5.27%` | `+2.32%` | `[3.21, 2.14, 1.82, 4.07, 4.91, 2.85]` |
| `G vs D` | `main` 12/4 0 µs vs 2L2W | `+4.00%` | `+3.99%` | 6/6 | `-3.30%` | `-4.29%` | `+0.80%` | `[3.58, 2.05, 4.42, 5.12, 5.9, 2.86]` |
| `H vs D` | `main` 12/4 50 µs vs 2L2W | `+2.77%` | `+2.86%` | 6/6 | `-2.79%` | `-4.23%` | `+2.38%` | `[2.41, 0.79, 2.94, 4.42, 4.01, 2.59]` |

## Phase 2 — Full Concurrency Curve (`main` Arms `D..H`, 4 Rotated Rounds, Release)

| C | Arm | Label | TPS (mean) | vs `E` TPS (med) | vs `D` TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 / P99 / P99.9 / Max (ms) | `B/op` | IOPS/op | SSD0 / SSD1 Util % |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |
| 1 | D | `main_2L_2W` | 9,358.1 | `+3.37%` (3/4) | baseline | 67.45 | 38.55 | 0.10 / 0.21 / 0.25 / 0.95 | 16,830.6 | 2.1269 | 16.5% / 22.8% |
| 1 | E | `main_4L_2W` | 9,390.1 | baseline | `-3.18%` | 65.49 | 37.54 | 0.10 / 0.21 / 0.25 / 0.57 | 16,953.4 | 2.1422 | 18.7% / 19.8% |
| 1 | F | `main_4L_2W_H4_static` | 3,699.7 | `-60.94%` (0/4) | `-60.45%` | 73.05 | 43.88 | 0.27 / 0.38 / 0.44 / 0.69 | 16,666.0 | 2.0990 | 1.3% / 8.6% |
| 1 | G | `main_4L_2W_h12_4_0us` | 9,000.9 | `-1.17%` (2/4) | `+0.33%` | 67.27 | 37.99 | 0.11 / 0.21 / 0.26 / 0.55 | 17,000.9 | 2.1428 | 28.9% / 10.9% |
| 1 | H | `main_4L_2W_h12_4_50us` | 9,262.1 | `-1.83%` (2/4) | `-0.27%` | 66.12 | 39.43 | 0.11 / 0.20 / 0.24 / 0.54 | 16,782.3 | 2.1254 | 13.2% / 27.6% |
| 16 | D | `main_2L_2W` | 89,694.3 | `+4.74%` (4/4) | baseline | 33.80 | 12.69 | 0.16 / 0.38 / 0.46 / 0.67 | 7,188.3 | 0.8681 | 59.5% / 54.6% |
| 16 | E | `main_4L_2W` | 85,544.1 | baseline | `-4.53%` | 36.61 | 14.99 | 0.17 / 0.39 / 0.47 / 0.78 | 9,356.4 | 1.1650 | 57.8% / 64.4% |
| 16 | F | `main_4L_2W_H4_static` | 48,082.8 | `-43.72%` (0/4) | `-46.43%` | 33.33 | 12.99 | 0.32 / 0.54 / 0.62 / 1.04 | 5,455.5 | 0.5331 | 21.9% / 20.0% |
| 16 | G | `main_4L_2W_h12_4_0us` | 84,163.6 | `-1.55%` (0/4) | `-5.92%` | 36.74 | 15.03 | 0.17 / 0.41 / 0.50 / 0.77 | 9,206.5 | 1.1435 | 59.8% / 58.4% |
| 16 | H | `main_4L_2W_h12_4_50us` | 83,224.4 | `-2.70%` (0/4) | `-7.01%` | 36.83 | 14.90 | 0.17 / 0.41 / 0.49 / 0.72 | 9,080.8 | 1.1262 | 58.6% / 58.2% |
| 32 | D | `main_2L_2W` | 143,465.4 | `+5.30%` (4/4) | baseline | 30.48 | 8.97 | 0.20 / 0.46 / 0.54 / 0.87 | 5,617.9 | 0.6312 | 63.5% / 63.0% |
| 32 | E | `main_4L_2W` | 136,440.7 | baseline | `-5.03%` | 32.31 | 10.71 | 0.22 / 0.47 / 0.56 / 1.07 | 7,302.9 | 0.8785 | 67.5% / 68.4% |
| 32 | F | `main_4L_2W_H4_static` | 83,535.1 | `-38.85%` (0/4) | `-41.69%` | 29.97 | 9.34 | 0.38 / 0.57 / 0.67 / 1.14 | 4,343.6 | 0.3651 | 23.5% / 23.9% |
| 32 | G | `main_4L_2W_h12_4_0us` | 110,148.8 | `-19.21%` (0/4) | `-23.28%` | 32.75 | 11.07 | 0.27 / 0.54 / 0.67 / 0.80 | 6,880.8 | 0.8075 | 51.1% / 55.0% |
| 32 | H | `main_4L_2W_h12_4_50us` | 109,188.1 | `-20.01%` (0/4) | `-24.15%` | 32.76 | 10.87 | 0.28 / 0.54 / 0.66 / 0.78 | 6,697.1 | 0.7798 | 47.8% / 49.8% |
| 64 | D | `main_2L_2W` | 218,198.7 | `+5.09%` (4/4) | baseline | 29.64 | 6.44 | 0.27 / 0.56 / 0.73 / 0.85 | 4,526.6 | 0.4352 | 64.1% / 67.0% |
| 64 | E | `main_4L_2W` | 207,193.2 | baseline | `-4.84%` | 30.41 | 7.67 | 0.29 / 0.56 / 0.76 / 1.08 | 5,606.2 | 0.6089 | 68.2% / 70.0% |
| 64 | F | `main_4L_2W_H4_static` | 142,479.2 | `-31.45%` (0/4) | `-34.80%` | 28.50 | 6.63 | 0.45 / 0.64 / 0.86 / 1.30 | 3,749.2 | 0.2711 | 28.0% / 30.1% |
| 64 | G | `main_4L_2W_h12_4_0us` | 150,953.0 | `-27.22%` (0/4) | `-30.68%` | 30.14 | 7.83 | 0.43 / 0.66 / 0.81 / 1.15 | 4,914.4 | 0.4879 | 47.3% / 48.0% |
| 64 | H | `main_4L_2W_h12_4_50us` | 150,113.5 | `-27.71%` (0/4) | `-31.17%` | 30.02 | 7.71 | 0.43 / 0.65 / 0.80 / 0.91 | 4,763.1 | 0.4655 | 43.6% / 45.1% |
| 128 | D | `main_2L_2W` | 295,065.3 | `+4.98%` (4/4) | baseline | 29.63 | 5.22 | 0.41 / 0.81 / 0.96 / 1.88 | 3,986.8 | 0.3391 | 68.2% / 68.7% |
| 128 | E | `main_4L_2W` | 281,229.3 | baseline | `-4.73%` | 29.87 | 5.91 | 0.45 / 0.77 / 0.90 / 1.14 | 4,646.9 | 0.4327 | 68.4% / 67.7% |
| 128 | F | `main_4L_2W_H4_static` | 243,271.9 | `-13.22%` (0/4) | `-17.62%` | 29.57 | 5.59 | 0.52 / 0.81 / 0.97 / 1.14 | 3,582.6 | 0.2387 | 46.1% / 46.4% |
| 128 | G | `main_4L_2W_h12_4_0us` | 244,846.6 | `-12.91%` (0/4) | `-17.09%` | 30.11 | 5.98 | 0.52 / 0.81 / 0.98 / 2.09 | 4,046.3 | 0.3247 | 55.9% / 55.2% |
| 128 | H | `main_4L_2W_h12_4_50us` | 243,642.2 | `-13.43%` (0/4) | `-17.59%` | 30.04 | 5.89 | 0.52 / 0.82 / 1.00 / 1.56 | 3,896.7 | 0.2984 | 51.3% / 51.9% |
| 512 | D | `main_2L_2W` | 381,925.5 | `+0.64%` (3/4) | baseline | 27.27 | 4.56 | 1.27 / 2.44 / 3.10 / 4.14 | 3,714.0 | 0.3053 | 73.2% / 73.3% |
| 512 | E | `main_4L_2W` | 379,130.3 | baseline | `-0.63%` | 27.48 | 4.74 | 1.27 / 2.82 / 3.46 / 4.63 | 4,017.4 | 0.3224 | 72.6% / 70.3% |
| 512 | F | `main_4L_2W_H4_static` | 384,641.9 | `+1.67%` (3/4) | `+0.58%` | 26.64 | 4.39 | 1.26 / 2.59 / 3.15 / 4.12 | 3,343.5 | 0.1925 | 56.7% / 57.1% |
| 512 | G | `main_4L_2W_h12_4_0us` | 386,525.2 | `+1.23%` (4/4) | `+0.75%` | 26.66 | 4.45 | 1.25 / 2.57 / 3.10 / 4.06 | 3,462.4 | 0.2133 | 59.3% / 60.8% |
| 512 | H | `main_4L_2W_h12_4_50us` | 386,068.3 | `+0.95%` (4/4) | `+1.24%` | 26.65 | 4.42 | 1.25 / 2.57 / 3.11 / 3.80 | 3,428.4 | 0.2071 | 58.5% / 60.0% |

### Z3 (This Run) vs C4 (PR #971) — Separating Hardware From Code

| Metric / Concurrency | C4 `#971` (`fdatasync` ~238 µs) | Z3 This Run (`fdatasync` ~22 µs) |
| --- | ---: | ---: |
| `4L_2W` off `C=1024` TPS | ~155k | **`399.1k`** (`2.57×`) |
| `4L_2W` static H4 `C=1024` TPS | ~214k | **`403.9k`** (`1.89×`) |
| Static H4 vs off at `C=64` | `+6.56%` | **`-31.45%`** |
| Static H4 vs off at `C=128` | `+42.71%` | **`-13.22%`** |
| Static H4 vs off at `C=512` | `+38.78%` | **`+1.67%`** |
| Static H4 vs off at `C=1024` | `+37.66%` | **`+1.81%`** |
| `12/4 + 50 µs` vs off at `C=32` | `-3.87%` | **`-20.01%`** |
| `12/4 + 50 µs` vs off at `C=64` | `+13.86%` | **`-27.71%`** |
| `12/4 + 50 µs` vs off at `C=128` | `+27.10%` | **`-13.43%`** |
| `12/4 + 50 µs` vs off at `C=1024` | `+30.49%` | **`+0.76%`** |

## Phase 3 — Diagnostic Batching & Adaptive Gate Counters (`bench`, 1 Run Each)

Diagnostic runs use `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`. Historical `#959` (`A/B/C`) does not expose placement-hold/hysteresis counters (`N/A`). All `10/10` `main` diagnostic runs passed `hold_starts == sum(releases)`.

| C | Arm | Label | Diag TPS | `tkt/page` | `pkd tkt/pg` | `solo%` | `F/SQE` | `tkt/fsync` | `syncs` | `frontier` | `hold_starts` | `hold_wait_ms` | `enter/exit` | `armed/cancelled` |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 128 | A | `959_2L_2W` | 281,469.9 | 2.554 | 2.764 | 11.925% | 1.786 | 14.83 | 37979 | 37979 | N/A | N/A | N/A | N/A |
| 128 | B | `959_4L_2W_FIX` | 260,138.5 | 2.392 | 2.744 | 20.198% | 1.689 | 9.38 | 55498 | 55498 | N/A | N/A | N/A | N/A |
| 128 | C | `959_4L_2W_H4_FIX` | 228,351.8 | 2.738 | 2.897 | 8.395% | 2.426 | 16.623 | 27489 | 27489 | N/A | N/A | N/A | N/A |
| 128 | D | `main_2L_2W` | 282,495.1 | 2.554 | 2.764 | 11.904% | 1.802 | 14.739 | 38353 | 38353 | 0 | 0.0 | 0/0 | 0/0 |
| 128 | E | `main_4L_2W` | 264,203.0 | 2.388 | 2.741 | 20.302% | 1.678 | 9.302 | 56833 | 56833 | 0 | 0.0 | 0/0 | 0/0 |
| 128 | F | `main_4L_2W_H4_static` | 228,109.5 | 2.738 | 2.899 | 8.48% | 2.402 | 16.555 | 27574 | 27574 | 56174 | 3713.188 | 0/0 | 0/0 |
| 128 | G | `main_4L_2W_h12_4_0us` | 230,235.3 | 2.53 | 2.823 | 16.113% | 1.94 | 12.496 | 36870 | 36870 | 37105 | 2484.339 | 9950/9950 | 0/0 |
| 128 | H | `main_4L_2W_h12_4_50us` | 228,907.3 | 2.591 | 2.84 | 13.521% | 2.022 | 13.499 | 33933 | 33933 | 43793 | 2969.062 | 7992/7989 | 9932/1940 |
| 1024 | A | `959_2L_2W` | 370,103.8 | 2.678 | 2.796 | 6.53% | 2.055 | 20.077 | 36920 | 36920 | N/A | N/A | N/A | N/A |
| 1024 | B | `959_4L_2W_FIX` | 382,353.2 | 2.664 | 2.835 | 9.317% | 2.419 | 16.826 | 45512 | 45512 | N/A | N/A | N/A | N/A |
| 1024 | C | `959_4L_2W_H4_FIX` | 389,423.0 | 2.842 | 2.925 | 4.3% | 3.188 | 25.172 | 31000 | 31000 | N/A | N/A | N/A | N/A |
| 1024 | D | `main_2L_2W` | 377,595.6 | 2.689 | 2.801 | 6.178% | 2.105 | 20.451 | 36982 | 36982 | 0 | 0.0 | 0/0 | 0/0 |
| 1024 | E | `main_4L_2W` | 383,754.7 | 2.669 | 2.832 | 8.898% | 2.404 | 17.093 | 44967 | 44967 | 0 | 0.0 | 0/0 | 0/0 |
| 1024 | F | `main_4L_2W_H4_static` | 390,053.6 | 2.839 | 2.922 | 4.31% | 3.089 | 24.623 | 31725 | 31725 | 48763 | 2418.607 | 0/0 | 0/0 |
| 1024 | G | `main_4L_2W_h12_4_0us` | 384,351.1 | 2.804 | 2.913 | 5.686% | 3.018 | 23.605 | 32624 | 32624 | 40372 | 1933.125 | 1998/1998 | 0/0 |
| 1024 | H | `main_4L_2W_h12_4_50us` | 390,114.8 | 2.813 | 2.916 | 5.409% | 3.089 | 24.044 | 32508 | 32508 | 40517 | 1976.338 | 1794/1792 | 2163/369 |

## Notes & Artifacts

1. Telemetry rates (`Worker CPU µs/op`, `B/op`, `IOPS/op`) are estimated from a ~1.0 s mid-run `/proc` + `/proc/diskstats` snapshot inside the 2 s steady window (`warmup = 0`). `ru_maxrss` is the exact kernel lifetime peak RSS reported by `wait4()`.
2. Latency sampling used `--latency-sample-every 1` for `C <= 32` and `10` for `C >= 64` (matching `#959`).
3. Archived files: [builds.json](builds.json), [fio_summary.json](fio_summary.json), [host-metadata.json](host-metadata.json), [main-lane-dirs-cli.patch](main-lane-dirs-cli.patch), [main-lane-io-diag.patch](main-lane-io-diag.patch), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_z3_cross_version_regression.py](run_z3_cross_version_regression.py), [runs.csv](runs.csv), [split_ssds.sh](split_ssds.sh), [summary.json](summary.json).
4. **Archived script provenance & future hardening:** `run_z3_cross_version_regression.py` and `split_ssds.sh` are preserved verbatim to match the executed GCP run (this Z3 VM had only the 50 GiB boot disk plus the two bundled Local NVMe SSDs verified via `lsblk`). Future runners should (a) run metadata/affinity/mount preflight checks before calling `RESULTS_DIR.mkdir()` so failed preflights do not block retries, and (b) verify Local SSD identity (e.g., `/dev/disk/by-id/google-local-nvme-ssd-*` / model check) before any destructive formatting in `split_ssds.sh`.
