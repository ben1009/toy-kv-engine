# RFC 042 PR 7/8 Z3 Dual-SSD V9 Lightweight Seal Qualification

This 38-run same-host Z3 Dual-SSD qualification compares **V9 Lightweight Seal** (`--pitr-format v9`)
against the **V8 Incremental Sealing** baseline (`--pitr-format v8`,
`TOYKV_PITR_V8_INCREMENTAL_SEAL=1`) on a single pinned `main` commit.

- **Single commit**: `0d82b5e272c21be26f5ce51dc8544481245bb88c` (PR #997 squash-merged `main`,
  completing RFC 042 PRs 1–6).
- **CLI patch**: `v9-bench-cli.patch` (SHA-256
  `b91335cfe707ea33c8aee626b74977acf60e49c662c74480706c8acd85ce9cb4`), isolated outside `main`.
- **Uninstrumented Release A/B (Phases 1–5, 34 runs)**: `--no-default-features` binary, same host
  and fixed `4L2W` topology.
- **Diagnostic Rotation-Pause Breakdown (Phase 6, 4 runs)**: `--features bench` binary, strictly
  separated from uninstrumented Release throughput scores.
- **Production defaults**: Unchanged (`PitrWriterFormat::V8`, `1L1W`, H4 disabled).

## Headline Findings & RFC 042 Section 8 Scorecard

| Metric (`z3-highmem-16-highlssd`, `4L2W`, `1 KiB`, H4 off) | V8 `inc_on` | V9 Lightweight Seal | Delta | RFC 042 Target | Status |
| --- | ---: | ---: | ---: | --- | --- |
| Independent Seal threads (`v8-inc-seal` + `v8-inc-aux`) | `8` (`4` + `4`) | **`0`** (`0` + `0`) | −100% | `0` | **PASS** |
| Independent Seal NVMe reads (`E` / `E_20s` / `D_ext`) | `912.1 / 795.0 / 748.1 MiB/s` | **`0.0 MiB/s`** | −100% | `0` | **PASS** |
| Rotation pause P50 / Max (`E_20s`, `bench`) | `163.65 / 169.22 ms` | **`5.91 / 6.08 ms`** | **−96.4% (27.7×)** | `≤10 ms` | **PASS** |
| Rotation pause P50 / Max (`D_ext`, `bench`) | `160.35 / 171.02 ms` | **`6.66 / 8.44 ms`** | **−95.8% (24.1×)** | `≤10 ms` | **PASS** |
| Short-run TPS (`E`, 2 s, `C=1024`, 0 rotations) | `346,741.0` | **`393,652.8`** (peak `398,110.8`) | **+13.53% (4/4)** | `390–400k` | **PASS** |
| Sustained TPS (`D_ext`, 45 s, `C=1024`, leveled) | `273,825.3` | **`290,009.8`** (peak `290,559.1`) | **+5.91% (3/3)** | `310–350k` | **PARTIAL** |
| `E_20s` TPS (20 s, `C=1024`, rotations) | `294,531.2` | **`301,555.4`** | **+2.39% (3/3)** | improve | **PASS** |
| Concurrency ladder TPS (`C=1 / C=16 / C=128`) | `7.5k / 62.7k / 197.7k` | **`9.3k / 77.3k / 233.2k`** | **+24.8% / +23.3% / +17.9% (6/6)** | no regression | **PASS** |
| Archive-paused rotation (`V9_paused`, 15 s, `256 MiB`/lane) | — | **`358,956.7 TPS`**, 13 pending gens | `0.0 MiB/s` read | bounded spool | **PASS** |
| Archive catch-up / sustainability (`D_ext`, 45 s) | `24` segs archived | **`24` archived segments (6 gens) + `24` `.v9idx`; `1` gen pending** (`3,607–3,685 MiB` sealed unarchived, `430–894 ms` age) | pending tail | non-growing backlog | **PENDING** |
| Steady P99 under active archival (`E_20s` / `D_ext` / `C=128`) | `7.10 / 7.81 / 1.85 ms` | `8.90 / 9.25 / 2.89 ms` | `+25.4% / +18.4% / +56.5%` | monitor | **WATCH** |

### Summary Takeaway

1. **V9 meets the structural, rotation-pause, short-run, and concurrency-ladder gates**:
   all 8 independent seal threads and all seal-side NVMe reads drop to **0**, rotation pauses fall
   **24–28×** from `160–171 ms` to **`5.9–8.4 ms`** (Max strictly `<10 ms`), `E` recovers to
   **`393,652.8 TPS`** (matching `#973` parity), and `V9` wins **16/16 paired Release throughput
   comparisons** (`E`: 4, `E_20s`: 3, `D_ext`: 3, `C=1`: 2, `C=16`: 2, `C=128`: 2; the 2 `V9_paused`
   runs have no V8 control). Long-run archive sustainability remains **Pending long-run validation**
   (180 s time-series backlog check).
2. **Total background CPU and NVMe reads drop by one-third in `D_ext`**, from
   `8.62 → 5.63 µs/op` (**−34.6%**, based on `/proc` polling; see telemetry caveat below) and
   `753.3 → 499.7 MiB/s` (**−33.7%**), eliminating V8's `1.58×` incremental-seal read
   amplification.
3. **Why `D_ext` lands at `290.0k` (below the `310–350k` target) and P99 rises under active
   archival**: unlike V8's continuous 1-thread archive reading warm page cache (`1.8 MiB/s`
   physical), V9's single-pass archive runs **`5` threads (`1` `v8-pitr-archive` + `4`
   `v9-verify`)** doing cold **`497.7–565.6 MiB/s`** physical NVMe reads in post-rotation bursts.
   Addressing that burst contention before PR 8 default promotion is the highest-leverage next step
   (see Section 4).

## 1. Environment, Builds, `fio` Gate, and Verification

| Parameter | Value |
| --- | --- |
| Source commit | `0d82b5e272c21be26f5ce51dc8544481245bb88c` (PR #997 squash-merged `main`) |
| CLI patch | `v9-bench-cli.patch` (SHA-256 `b91335cfe707ea33c8aee626b74977acf60e49c662c74480706c8acd85ce9cb4`) |
| Compiler (builds) | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` (per `builds.json`; host default outside pin: `rustc 1.101.0 (4fe83d837 2026-12-22)` per `host-metadata.json`) |
| `release` binary | `--no-default-features`, SHA-256 `c3525dd56431d83155a73dfcf65ba181c3f6cb29c77833d992bc849c99561695` (`51.43 s`) |
| `bench` binary | `--features bench`, SHA-256 `dfdd4cbd72aad2508f05a7e9680a84b32fd10b065f185dc8b0232096c7944bf5` (`47.95 s`) |
| Machine type | `z3-highmem-16-highlssd` (`us-east1-b`, verified via guest metadata) |
| CPU / kernel | 16 vCPU (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), affinity `0..15`, kernel `7.0.0-1022-gcp` |
| Storage | Dual independent NVMe Local SSDs (`/dev/nvme1n1 -> /mnt/ssd0`, `/dev/nvme2n1 -> /mnt/ssd1`, `ext4 rw,noatime`, no RAID, `st_dev` `66310` / `66309`) |
| Fixed WAL topology | `4L2W`, `W/lane=256`, `W_total=1024`, `P=4`, `tokio_threads=10`, 1 KiB values, H4 off |
| Archive verification | [`z3-v9-qualification.tgz`](z3-v9-qualification.tgz) + [`z3-v9-qualification.tgz.sha256`](z3-v9-qualification.tgz.sha256) (`75 KB`, SHA-256 `eb79678e91a6d046cab0f8914bf071cd22f776602ac9f3b1c0f4ee1fa4b1b197`, `complete: true`, `38/38` `result.json` + `run-metadata.json` pairs verified) |
| Cloud cleanup | Terraform destroyed all 5 temporary resources; `gcloud` inventory verified `0` instances, `0` disks, `0` firewall rules, `0` subnets, `0` networks |

Note on post-run script hardening: after the Z3 run completed and the verified archive above was
collected, `split_ssds.sh` (exclusive `flock`, MD member verification, mount-source verification,
and full partition/holder mount checks) and `run_z3_v9_qualification.py` (`SIGTERM`/`SIGINT`
process-group forwarding/reaping and running read-only preflight before creating `RESULTS_DIR`) were
hardened in response to PR review. All raw benchmark data, CSV/JSON summaries, and archive
checksums remain unchanged.

Note on `v9-bench-cli.patch`: in `main` (`0d82b5e2`), `Wal::from_v8_multi_lane` hardcodes
`format_version: WAL_FORMAT_VERSION_V8`, so `pitr_status().active_wal_format_version` reports
`Some(8)` on a live Active V9 multi-lane MemTable. The isolated CLI patch identifies Active V9 runs
in `write-perf` via `status.archive_telemetry.is_some()` (populated strictly when
`wal_lane_count >= 2` and lane 0's persisted format is `PitrWalFormat::V9`). It also adds
`TOYKV_BENCH_V9_ARCHIVE_PAUSED=1` solely for Phase 5.

### Upfront `fio` Gate (Passed)

| Device | Write BW (MiB/s) | Write IOPS | Write clat mean / P99 (µs) | `fdatasync` mean / P99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| `ssd0` (`nvme1n1`) | 1,400.31 | 89,620.1 | 29.38 / 57.60 | 14.71 / 122.37 |
| `ssd1` (`nvme2n1`) | 1,473.06 | 94,276.1 | 28.95 / 55.55 | 12.92 / 101.89 |

Bandwidth asymmetry: **4.94%** (`<= 15%`), `fdatasync` mean: `14.71 / 12.92 µs` (`<= 40 µs`),
write BW: `>= 1,000 MiB/s` on both devices.

## 2. Uninstrumented Release A/B Results (Phases 1–5, 34 Runs)

| Phase / Arm | Mode | n | TPS | CPU/op (µs) | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | NVMe Read (MiB/s / B/op) | Write (MiB/s / WA) | SST / ArchWAL / Seal / v9idx / RemWAL |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `E` (2 s, `C=1024`) | `v8_inc_on` | 4 | 346,741.0 | 34.62 | 2.83 | 5.13 | 6.62 | 8.38 | 921.1 / 2,785.6 | 1,244.8 / 3.603 | 0 / 0 / 0 / 0 / 4 |
| `E` (2 s, `C=1024`) | `v9` | 4 | **393,652.8** | **26.56** | **2.49** | **4.74** | 6.87 | 8.91 | **0.0 / 0.0** | 1,453.7 / 3.706 | 0 / 0 / 0 / 0 / 4 |
| `E_20s` (20 s, `C=1024`) | `v8_inc_on` | 3 | 294,531.2 | 40.82 | 3.18 | 7.10 | 14.44 | 174.91 | 801.7 / 2,854.1 | 1,763.0 / 6.006 | 2 / 11 / 11 / 0 / 8 |
| `E_20s` (20 s, `C=1024`) | `v9` | 3 | **301,555.4** | **38.21** | **3.00** | 8.90 | 15.53 | **25.20** | **568.3 / 1,976.2** | 1,910.8 / 6.359 | 2 / 12 / 0 / 12 / 8 |
| `D_ext` (45 s, `C=1024`) | `v8_inc_on` | 3 | 273,825.3 | 43.71 | 3.38 | 7.81 | 55.54 | 176.64 | 753.3 / 2,884.7 | 1,761.1 / 6.454 | 6 / 24 / 24 / 0 / 8 |
| `D_ext` (45 s, `C=1024`) | `v9` | 3 | **290,009.8** | **40.04** | **3.08** | 9.25 | **38.39** | **108.25** | **499.7 / 1,806.7** | 1,890.7 / 6.542 | 6 / 24 / 0 / 24 / 8 |
| `C1` (10 s, lev) | `v8_inc_on` | 2 | 7,470.5 | 103.93 | 0.12 | 0.27 | 0.34 | 2.03 | 118.6 / 16,647.5 | 121.4 / 16.300 | 0 / 0 / 0 / 0 / 4 |
| `C1` (10 s, lev) | `v9` | 2 | **9,328.8** | **67.00** | **0.10** | **0.21** | **0.29** | **1.41** | **0.0 / 0.0** | 151.9 / 16.331 | 0 / 0 / 0 / 0 / 4 |
| `C16` (10 s, lev) | `v8_inc_on` | 2 | 62,686.2 | 59.96 | 0.23 | 0.55 | 2.45 | 38.96 | 538.3 / 9,004.1 | 547.6 / 8.764 | 0 / 1 / 1 / 0 / 6 |
| `C16` (10 s, lev) | `v9` | 2 | **77,312.1** | **51.46** | **0.18** | 0.56 | 2.58 | **9.35** | **347.1 / 4,706.9** | 1,036.3 / 13.450 | 0 / 2 / 0 / 2 / 8 |
| `C128` (10 s, lev) | `v8_inc_on` | 2 | 197,742.1 | 45.56 | 0.60 | 1.85 | 3.63 | 147.13 | 781.2 / 4,142.5 | 1,249.2 / 6.339 | 0 / 4 / 4 / 0 / 8 |
| `C128` (10 s, lev) | `v9` | 2 | **233,220.1** | **36.43** | **0.47** | 2.89 | 4.44 | **13.73** | **404.3 / 1,818.0** | 1,470.4 / 6.326 | 1 / 4 / 0 / 4 / 4 |
| `V9_paused` (15 s, 256m) | `v9_paused` | 2 | **358,956.7** | **30.32** | 2.66 | 6.21 | 23.58 | 69.10 | **0.0 / 0.0** | 1,589.7 / 4.444 | 7 / 0 / 0 / 0 / 56 |

### Paired Mean Deltas (`v9` vs `v8_inc_on`, Release)

| Phase | TPS Delta (wins) | CPU/op Delta | P99 Delta | Total Seal+Archive CPU (µs/op) | Aggregate NVMe Read (MiB/s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `E` (2 s, 0 rot) | **+13.53%** (`4/4`) | **−23.27%** | **−7.64%** | `6.17 → 0.00` (**−100.0%**) | `921.1 → 0.0` (**−100.0%**) |
| `E_20s` (20 s) | **+2.39%** (`3/3`) | **−6.40%** | +25.36% | `8.40 → 6.16` (**−26.7%**) | `801.7 → 568.3` (**−29.1%**) |
| `D_ext` (45 s) | **+5.91%** (`3/3`) | **−8.40%** | +18.42% | `8.62 → 5.63` (**−34.6%**) | `753.3 → 499.7` (**−33.7%**) |
| `C1` (10 s) | **+24.81%** (`2/2`) | **−35.55%** | **−22.08%** | `25.49 → 0.00` (**−100.0%**) | `118.6 → 0.0` (**−100.0%**) |
| `C16` (10 s) | **+23.33%** (`2/2`) | **−14.18%** | +1.36% | `13.89 → 13.18` (−5.1%) | `538.3 → 347.1` (**−35.5%**) |
| `C128` (10 s) | **+17.94%** (`2/2`) | **−20.05%** | +56.45% | `10.29 → 5.44` (**−47.1%**) | `781.2 → 404.3` (**−48.2%**) |

### Per-Round Pairs (`E`, `E_20s`, `D_ext`)

| Phase / Round | TPS (`v8_inc_on` → `v9`) | CPU/op (µs) | P99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: |
| `E` `r1` | 345,623.5 → 391,987.5 (+13.41%) | 34.49 → 26.71 | 5.18 → 4.66 | 8.44 → 8.20 |
| `E` `r2` | 345,170.7 → 390,762.0 (+13.21%) | 34.77 → 26.72 | 5.18 → 4.77 | 7.44 → 9.04 |
| `E` `r3` | 346,393.3 → 393,751.1 (+13.67%) | 34.80 → 26.51 | 5.13 → 4.94 | 9.20 → 9.44 |
| `E` `r4` | 349,776.4 → 398,110.8 (+13.82%) | 34.41 → 26.31 | 5.04 → 4.60 | 8.42 → 8.97 |
| `E_20s` `r1` | 294,030.9 → 303,833.5 (+3.33%) | 40.92 → 37.93 | 7.11 → 8.89 | 173.47 → 24.61 |
| `E_20s` `r2` | 294,519.4 → 298,155.1 (+1.23%) | 40.86 → 38.62 | 7.15 → 9.20 | 173.88 → 26.52 |
| `E_20s` `r3` | 295,043.3 → 302,677.6 (+2.59%) | 40.69 → 38.09 | 7.05 → 8.62 | 177.40 → 24.46 |
| `D_ext` `r1` | 274,501.5 → 290,432.0 (+5.80%) | 43.58 → 40.00 | 7.83 → 9.15 | 177.39 → 110.98 |
| `D_ext` `r2` | 272,060.7 → 289,038.4 (+6.24%) | 44.01 → 40.17 | 7.90 → 9.28 | 180.97 → 115.60 |
| `D_ext` `r3` | 274,913.7 → 290,559.1 (+5.69%) | 43.55 → 39.95 | 7.71 → 9.33 | 171.55 → 98.16 |

### Per-Thread-Group Telemetry (Release Means)

| Phase | Mode | Group | Max Threads | CPU% (µs/op) | `rchar` (MiB/s) | `read_bytes` (MiB/s) | `vol_cs`/s |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| `E` | `v8_inc_on` | `inc_seal` / `inc_aux` | 4.0 / 4.0 | 169.0% (4.87) / 45.0% (1.30) | 600.0 / 0.0 | **912.1** / 0.0 | 14,689.5 / 12,052.8 |
| `E` | `v9` | `worker` / `tokio` | 2.0 / 12.0 | 175.7% (4.46) / 828.1% (21.04) | 0.1 / 0.0 | **0.0** / 0.0 | 21,092.3 / 144,175.7 |
| `E_20s` | `v8_inc_on` | `inc_seal` / `inc_aux` | 4.0 / 4.0 | 145.0% (4.92) / 39.8% (1.35) | 512.3 / 0.0 | **795.0** / 0.0 | 12,481.3 / 9,799.8 |
| `E_20s` | `v8_inc_on` | `v9_archive` (V8 arch) | 1.0 | 62.5% (2.12) | 465.2 | **1.4** | 110.8 |
| `E_20s` | `v9` | `v9_archive` (arch+verify) | **5.0** | 185.6% (6.16) | 565.4 | **565.6** | 2,924.4 |
| `D_ext` | `v8_inc_on` | `inc_seal` / `inc_aux` | 4.0 / 4.0 | 134.5% (4.91) / 37.7% (1.38) | 474.7 / 0.0 | **748.1** / 0.0 | 11,853.1 / 9,047.4 |
| `D_ext` | `v8_inc_on` | `v9_archive` (V8 arch) | 1.0 | 63.8% (2.33) | 473.5 | **1.8** | 129.8 |
| `D_ext` | `v9` | `v9_archive` (arch+verify) | **5.0** | 163.4% (5.63) | 497.6 | **497.7** | 2,592.1 |
| `C128` | `v8_inc_on` | `inc_seal` / `inc_aux` / arch | 4.0 / 4.0 / 1.0 | 6.85 / 0.96 / 2.48 µs/op | 424.4 / 0.0 / 364.4 | **777.4** / 0.0 / 0.8 | 11,747.9 / 6,174.8 / 115.9 |
| `C128` | `v9` | `v9_archive` (arch+verify) | **5.0** | 126.9% (5.44) | 404.0 | **404.1** | 2,054.8 |
| `V9_paused` | `v9_paused` | `v9_archive` | 1.0 | 0.0% (0.00) | 0.0 | **0.0** | 0.8 |

Every V9 and `V9_paused` run recorded **`inc_seal_threads_max = 0`** and
**`inc_aux_threads_max = 0`**. Every `v8_inc_on` run recorded `4` and `4`.

**Telemetry polling caveat (`v9_archive` scoped workers)**: V9 creates scoped lane archive workers
via `std::thread::scope` per generation and joins them after each batch. Because
`run_z3_v9_qualification.py` polls `/proc/<pid>/task` every 50 ms, a worker that finishes and exits
between two snapshots loses its final partial-interval CPU and I/O deltas from the `v9_archive`
bucket. In `D_ext`, sampled thread-group CPU sums to **`39.66 µs/op`** vs exact process CPU
(`getrusage`) **`40.04 µs/op`** (`0.39 µs/op` / **`0.97%`** gap) for V9, and **`43.24 µs/op`** vs
**`43.71 µs/op`** (`0.48 µs/op` / **`1.09%`** gap) for V8. Exact process CPU (**−8.40%** in
`D_ext`), TPS, latency, and device-wide `/proc/diskstats` I/O statistics are unaffected.
`run_z3_v9_qualification.py` is preserved unchanged as the historical runner; future qualification
runners should capture per-worker counters before exit or retain persistent archive workers.

### V9 Archive Stability & Spool Telemetry

| Phase (`v9` / `v9_paused`) | Archived Gens / Segs | `.v9idx` Files | Pending Gens | Oldest Gen Age (ms) | Spool Used (MiB / % of 20 GiB) | Per-Lane Active Tput (MiB/s)* | Aggregate `rchar` / `read_bytes` (MiB/s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `E` (2 s, 0 rot) | 0.0 / 0.0 | 0.0 | 0.0 | — | 1,427 / 7.0% | 0.0 | 0.0 / 0.0 |
| `E_20s` (20 s) | 3.0 / 12.0 | 12.0 | 0.0 | — | 6,005 / 29.3% | 256.1 | 565.4 / 565.6 |
| `D_ext` (45 s) | 6.0 / 24.0 | 24.0 | 1.0 | 624 | 7,607 / 37.1% | 246.0 | 497.6 / 497.7 |
| `C16` (10 s) | 0.5 / 2.0 | 2.0 | 0.5 | 3,197 | 4,446 / 21.7% | 146.8 | 345.4 / 345.6 |
| `C128` (10 s) | 1.0 / 4.0 | 4.0 | 0.0 | — | 6,848 / 33.4% | 275.1 | 404.0 / 404.1 |
| `V9_paused` (15 s) | 0.0 / 0.0 | 0.0 | **13.0** | 16,838 | 11,937 / 58.3% | 0.0 | 0.0 / 0.0 |

\*`archive_throughput_bytes_per_sec` sums **per-lane** `active_duration_ns` in the denominator
(`record_segment_archived` in `kv-engine/src/pitr/v9_archive.rs`), so it reports single-lane
streaming verification throughput (`246–275 MiB/s`). Read rates (`rchar` / `read_bytes`) are **not**
committed archive throughput, and the 45 s end-of-run snapshots alone do not establish long-run
non-growing backlog. Per-round `D_ext` end-of-run state in `runs.csv`:

| Round | Archived Gens / Segs | Pending Gens | Sealed Unarchived (MiB) | Oldest Gen Age (ms) |
| --- | ---: | ---: | ---: | ---: |
| `r1` | `6` / `24` | `1` | `3,685.0` | `430.2` |
| `r2` | `6` / `24` | `1` | `3,617.0` | `894.1` |
| `r3` | `6` / `24` | `1` | `3,606.9` | `547.5` |

Because `pitr_status_summary` is sampled at the end of each run while the active WAL fills up
between rotations, end-of-run `backlog_slope` reflects the active-WAL sawtooth fill rate
(`~590–633 MiB/s`). Long-run archive sustainability is therefore marked **Pending long-run
validation** (to be tested via a 180 s sustained run with 1 s backlog time-series sampling).

## 3. Diagnostic Rotation-Pause Breakdown (Phase 6, 4 `bench` Runs)

Phase 6 uses the separate `--features bench` binary (`dfdd4cbd...`) and is strictly diagnostic.
All `17` recorded rotation events completed inside the measurement window (`cross_window_excluded = 0`).

| Arm | Mode | Events (in / excl) | Adm Stopped P50 / P95 / P99 / Max (ms) | Seal Total P50 / Max (ms) | Truncate Sync P50 (ms) | Create Successor P50 (ms) | Persist Manifest P50 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `E_20s` | `v8_inc_on` | 3 / 0 | 163.65 / 168.67 / 169.11 / 169.22 | 163.63 / 169.22 | 0.571 | 2.952 | 0.853 |
| `E_20s` | `v9` | 3 / 0 | **5.91 / 6.06 / 6.08 / 6.08** | **5.91 / 6.08** | 0.405 | 2.517 | 0.441 |
| `D_ext` | `v8_inc_on` | 5 / 0 | 160.35 / 169.45 / 170.71 / 171.02 | 160.35 / 171.02 | 0.629 | 2.569 | 1.035 |
| `D_ext` | `v9` | 6 / 0 | **6.66 / 8.14 / 8.38 / 8.44** | **6.66 / 8.44** | 0.476 | 2.621 | 0.464 |

In Phase 6 diagnostic runs, TPS was `283,973.8 → 292,663.0 (+3.06%)` on `E_20s` and
`267,645.5 → 277,958.9 (+3.85%)` on `D_ext`.

## 4. Root-Cause Attribution & Pre-PR-8 Follow-Ups

1. **Why V9 eliminated seal reads yet still reads `~498–566 MiB/s` from NVMe during archival**:
   In V8, `v8-inc-seal` continuously read the active `O_DIRECT`-written WAL into the Linux page
   cache (`748–795 MiB/s` physical reads, `1.58×` read amp), so V8's single-thread archiver later hit
   page cache (`1.4–1.8 MiB/s` physical reads). V9 removes `v8-inc-seal`/`v8-inc-aux`, so
   `v9_archive` performs the **only** read of the cold `O_DIRECT`-written WAL — at **`1.00×` read
   amplification**, cutting total NVMe reads by **−33.7%** (`D_ext`) and total seal+archive CPU by
   **−34.6%**.
2. **Why `D_ext` P99 rose `+18.4%` (`E_20s` `+25.4%`, `C=128` `+56.5%`) and TPS stopped at `290.0k`**:
   Right after each coordinated rotation, `v9_archive` activates **5 threads (`1` `v8-pitr-archive`
   + `4` `v9-verify`)** doing bursty CPU verification and cold NVMe reads (`~500–566 MiB/s`),
   competing with foreground `tokio` / `worker` threads. Note that the `~69k TPS` gap between
   `D_ext` (`290,010 TPS`, `45 s`, `1 GiB`/lane segment, `2 GiB` target SST) and `V9_paused`
   (`358,957 TPS`, `15 s`, `256 MiB`/lane segment, `512 MiB` target SST) is **confounded** by
   measurement duration, segment size, and SST size, so it cannot be attributed solely to archival
   without a controlled single-variable comparison.
3. **Recommended next-round single-variable experiment before PR 8 (default promotion)**:
   Stop further Seal-side optimization and focus on Archive scheduling and traffic smoothing.
   Keep `4L2W`, `T10`, `C=1024`, `1 KiB`, and identical `1 GiB`/lane segment and `2 GiB` target
   SST across 4 interleaved arms (`45 s` × 3 rounds):

   | Arm | Configuration |
   | --- | --- |
   | A | V8 `inc_on` |
   | B | V9 `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=1` |
   | C | V9 `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=2` |
   | D | V9 `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=4` |

   Follow up with a **180 s sustained run** on the best V9 arm sampling archive backlog bytes and
   oldest pending generation age every 1 s.

   **PR 8 default-promotion gates**:
   - Sustained TPS `≥ 310k`
   - P99 `≤ V8`
   - Rotation Max `< 10 ms`
   - Archive backlog shows no sustained growth over 180 s

   Additionally, fix `Wal::format_version()` / `MemTable::wal_format_version()` (and the
   `Wal::is_v8()` call sites) so live Active V9 multi-lane MemTables report `Some(9)` instead of
   `Some(8)` without relying on `archive_telemetry.is_some()`. **Keep `PitrWriterFormat::V8` as
   production default** until these gates pass.
