# RFC 041 M2 Multi-Lane V8 Rotation Phase Attribution on Z3 Dual-SSD (2026-12-31)

Same-host, diagnostic Z3 attribution run comparing **`1L1W`**, **`2L2W`**, **`4L2W`**, and **`4L4W`** with the PR #982 per-phase Multi-Lane V8 rotation instrumentation (`--no-default-features --features bench`, **12 runs + 2 `fio` baseline checks**, Dual-SSD only, `C=1024`, `1 KiB` value, `3 s` warmup + `20 s` measure, `3` interleaved rounds) on a verified **`z3-highmem-16-highlssd`** host in **`us-east1-b`**. Engine commit: **`6cbae92315c0e43e8226fa5aa8243458517e836e`** (post-PR #982). Production defaults (`1L1W`, H4 disabled) remain unchanged.

> **Diagnostic Scope:** This suite runs a `release + bench` binary specifically to attribute rotation stall phases. Reported throughput and latency figures are diagnostic only and must not be cited as unprofiled performance scores.

## Executive Verdict

- **Decision gate PASSED decisively (`ReadAndHash` = `99.39%–99.56%` of `admission_stopped` pause time, threshold `> 80%`).** Across `66` strictly-in-window Multi-Lane rotation events (`2L2W`: `21/24`, `4L2W`: `24/25`, `4L4W`: `21/24`; `7` cross-window events excluded), synchronous full-WAL `ReadAndHash` (`build_v8_seal_from_reader` + `Sha256::digest`) consumes **`2,039.87–2,206.45 ms` median** per rotation (`min = 99.00%`, `max = 99.66%` of `admission_stopped`).
- **Every other Multi-Lane rotation phase combined takes only `~9–14 ms` median** (`0.44%–0.61%` of `admission_stopped`), matching single-lane `1L1W`'s **`8.65 ms` median** (where `66/66` rotations hit background incremental sealing with `0.00 MiB` median tail).
- **20 s runs support the `state_lock` contention hypothesis (pending verification):** On `20 s` runs, Multi-Lane completed `7.0–8.0` flushes per run (`flush_build_sst.count`: `7.0` on `2L2W`, `8.0` on `4L2W`, `7.0` on `4L4W`) and ended with `17.7–28.3` on-disk SST files (`sst_count` reflects post-exit on-disk files affected by leveled compaction rather than raw flush count), with `archived_wal_files == archived_seal_files`. Together with `flush_wait_state_lock = 3.66–12.48 s` and `admission_stopped = 16.14–16.70 s` out of `20 s` (versus `204.7 ms` on `1L1W`), this supports the `state_lock` contention hypothesis while leaving room for further verification once rotation pauses are eliminated.
- **Serial `ReadAndHash` throughput caps at `~114 MiB/s` across all Multi-Lane topologies:** Computing aggregate `tail_bytes / ReadAndHash` across strictly-in-window events yields **`114.37 MiB/s`** (`2L2W`), **`113.14 MiB/s`** (`4L2W`), and **`113.71 MiB/s`** (`4L4W`). A single serial background scanner at `~114 MiB/s` cannot keep up with `350k–400k` TPS (`~360–420 MiB/s` logical writes), so Multi-Lane background incremental sealing must scan lanes in parallel to keep tail backlog bounded.
- **Next step:** Proceed directly to **Multi-Lane Background Incremental Sealing** in 3 PRs (per-lane incremental seal state → parallel background scanning & rotation handover → Z3 full-production-pipeline verification).

## Build, Hardware & Verification Provenance

- **Machine / Zone (guest-metadata verified, no C4 fallback):** `z3-highmem-16-highlssd` in `us-east1-b` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs pinned `0..15`, kernel `7.0.0-1022-gcp`, `x86_64`).
- **Storage:** Independent NVMe Local SSDs verified via `/dev/disk/by-id/google-local-nvme-ssd-0` and `/dev/disk/by-id/google-local-nvme-ssd-1` ([`split_ssds.sh`](split_ssds.sh), formatted with `mkfs.ext4 -F -m 0 -E lazy_itable_init=0,lazy_journal_init=0`, mounted `rw,noatime`): `ssd0` = `/dev/nvme1n1` (`st_dev=66310`), `ssd1` = `/dev/nvme2n1` (`st_dev=66309`).
- **Rust toolchain:** Build used `rustc 1.102.0-nightly (75a3786af 2026-11-30)` via `rust-toolchain` (`builds.json`). (`host-metadata.json` records host default `rustc 1.101.0 (4fe83d837 2026-12-22)` prior to entering the repo.)
- **Source commit & CLI-only patch:** `6cbae92315c0e43e8226fa5aa8243458517e836e` + [`main-prod-pipeline-cli.patch`](main-prod-pipeline-cli.patch) (SHA-256 `9563f919317440c9084243ebd276a673efbed739db7edfb642f3ea912c3f9133`; adds only `--wal-v8-lane-dirs` and `--pitr-repository` to `write-perf.rs`, zero engine changes).
- **Binary (`builds.json`):** `bench` (`--no-default-features --features bench`), SHA-256 `3800e47e30fd48df3955adb4136d40c5a7cce64445c979b1e94a0c2edb13fa18` (`51.67 s`).
- **Off-host archive:** `z3-m2-rotation-attr.tgz` verified via `sha256sum -c OK` (`e2d70c825fac8deb5ef3d0111e31923f481eb8f5bf4a4c31c730f336378155e4`), `summary.json` `complete=true` (`12/12`, `139` rotation events), `remote-exit.json` `failed=false` (`runs_started=12`), all `12/12` `{result.json, run-metadata.json}` pairs verified (`rc=0`).
- **GCP teardown:** `terraform destroy` destroyed all `5` temporary resources (`instance`, `lifetime`, `ssh firewall`, `subnet`, `network`); `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes` were all verified `absent`.

## Upfront `fio` Baseline Gate (`4 jobs, 16 KiB, direct=1, fdatasync=1, 5 s`)

| Disk | Write MiB/s | Write IOPS | Write `clat` mean / p99 (µs) | `fdatasync` mean / p99 (µs) | Gate |
| --- | ---: | ---: | ---: | ---: | --- |
| `ssd0` (`/dev/nvme1n1`) | 1,467.94 | 93,948.2 | 28.72 / 52.99 | 13.29 / 107.01 | PASS |
| `ssd1` (`/dev/nvme2n1`) | 1,380.36 | 88,342.9 | 29.85 / 59.14 | 14.89 / 120.32 | PASS |

BW asymmetry: **`5.97%`** (threshold `<= 15%`).

## Experimental Configuration

- **Layout:** Dual-SSD only (`db` on `ssd0`, archive repository on `ssd1`, Multi-Lane WAL striped `lane0 → ssd0`, `lane1 → ssd1`, odd lanes on `ssd1`).
- **Schedule (`plan.json`):** `3` interleaved rounds (`A,B,C,D`, `D,C,B,A`, `B,D,A,C`) = `12` runs (`3 s` warmup + `20 s` measure each).
- **Common args:** `write-perf --bench wal_async_point --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction leveled --timed-steady --no-cleanup --threads 1024 --value-size 1024 --target-sst-size 33554432 --memtable-limit 4 --tokio-threads 10 --pitr-max-unarchived-bytes 2147483648 --latency-sample-every 16`
- **Fixed aggregate WAL generation budget:** `256 MiB` (`1L`: `256 MiB`, `2L`: `128 MiB/lane`, `4L`: `64 MiB/lane`).
- **Uniform global `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4`**, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS` = `1024` (`1L`) / `512` (`2L`) / `256` (`4L`), H4 disabled.
- **Cross-window event filter (per PR #982 P2 review):** `rotation_events.csv` marks `strictly_in_window = true` only when `started_offset_ms > 0`, `started_offset_ms + seal_total_full_ms < 20,000 ms`, and `admission_stopped_clipped_ms >= 0.95 * seal_total_full_ms`.

## Per-Event Non-Overlapping Phase Attribution (`rotation_events.csv`, Strictly In-Window Only)

Parent spans (`V8SealPrepare`, `V8SealInstallSidecar`, `V8SealInstallSuccessor`, `V8SealTotal`) are decomposed into **mutually exclusive** buckets with zero double-counting. `Residual` covers `SyncWal`, `WaitActiveMemtableLock`, and unbucketed control/setup overhead inside `V8SealTotal`.

### Single-Lane Reference (`1L1W`, `66/66` In-Window Events, `0` Excluded)

- Incremental seal hit rate: **`66/66`** (`tail_MiB`: med `0.00`, mean `0.03`, max `0.54`).
- `admission_stopped_ms`: med **`8.65`**, mean `9.31` (min `7.25`, max `21.24`).
- `seal_total_ms`: med **`8.64`**, mean `9.29` (min `7.24`, max `21.23`).
- `prepare_ms`: med `5.36`, mean `5.57` | `install_successor_ms`: med `1.73`, mean `2.26` | `wait_state_lock_ms`: med `0.00`.

### Multi-Lane Mutually Exclusive Breakdown (Medians / Median Share of `admission_stopped`)

| Phase | `2L2W` (`21/24` in, `3` excl.) | `4L2W` (`24/25` in, `1` excl.) | `4L4W` (`21/24` in, `3` excl.) |
| --- | ---: | ---: | ---: |
| Tail sealed MiB (med / range) | `252.41` (`240.87–256.00`) | `227.91` (`209.93–245.82`) | `241.86` (`219.71–248.41`) |
| `admission_stopped_ms` (med / mean) | **`2,216.44`** / `2,212.33` | **`2,060.11`** / `2,023.90` | **`2,133.30`** / `2,116.90` |
| `seal_total_ms` (med / mean) | **`2,216.44`** / `2,212.33` | **`2,060.11`** / `2,023.89` | **`2,133.30`** / `2,116.90` |
| **`ReadAndHash`** | **`2,206.45 ms`** (`99.56%` / mean `99.58%`) | **`2,039.87 ms`** (`99.39%` / mean `99.35%`) | **`2,119.94 ms`** (`99.42%` / mean `99.39%`) |
| `StageSidecar` | `3.41 ms` (`0.15%`) | `3.70 ms` (`0.18%`) | `3.46 ms` (`0.16%`) |
| `PrepareOther` | `0.20 ms` (`0.01%`) | `0.40 ms` (`0.02%`) | `0.39 ms` (`0.02%`) |
| `TruncateSyncWal` | `0.27 ms` (`0.01%`) | `0.53 ms` (`0.03%`) | `0.49 ms` (`0.02%`) |
| `PublishSidecar` | `0.18 ms` (`0.01%`) | `0.36 ms` (`0.02%`) | `0.33 ms` (`0.02%`) |
| `PersistManifest` (all 4 records) | `0.77 ms` (`0.03%`) | `0.95 ms` (`0.05%`) | `0.94 ms` (`0.04%`) |
| `CreateSuccWal` | `1.39 ms` (`0.06%`) | `2.58 ms` (`0.13%`) | `2.48 ms` (`0.12%`) |
| `StartSuccWorkers` | `0.55 ms` (`0.02%`) | `0.83 ms` (`0.04%`) | `0.96 ms` (`0.04%`) |
| `WaitStateLock` | `0.00 ms` (`0.00%`) | `0.00 ms` (`0.00%`) | `0.00 ms` (`0.00%`) |
| `Residual` (incl. `SyncWal` / `WaitActiveMemtableLock` / `InstallOther`) | `2.72 ms` (`0.13%`) | `2.64 ms` (`0.14%`) | `2.88 ms` (`0.13%`) |
| **`ReadAndHash / admission_stopped` (min–max)** | **`99.52%–99.66%`** | **`99.00%–99.51%`** | **`99.06%–99.52%`** |

*Note:* `PitrStopAdmissionCapture` executes immediately **before** `begin_admission_stopped` / `V8SealTotal`; from `runs.csv`, its mean per rotation is `1.60 ms` (`1L1W`), `1.01 ms` (`2L2W`), `1.78 ms` (`4L2W`), and `0.89 ms` (`4L4W`). Aggregate `ReadAndHash` scan rate (`sum(tail_MiB) / sum(ReadAndHash_s)`) is virtually identical across topologies: **`114.37 MiB/s`** (`2L2W`), **`113.14 MiB/s`** (`4L2W`), and **`113.71 MiB/s`** (`4L4W`), highlighting the need for parallel per-lane background scanning.

## Aggregate Clipped Sub-Phase & Pipeline Diagnostic Summary (`runs.csv`, 3-Run Means)

### Per-Rotation Mean Across 3 Runs (Clipped to `20 s` Window)

| Arm | `n_rot` | `sync_wal` | `persist_bdy` | `wait_sl` | `wait_mt` | `read_hash` | `stage` | `persist_start` | `trunc_sync` | `pub_sidecar` | `persist_sealed` | `create_succ` | `start_workers` | `persist_newmt` | `seal_tot` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1L1W` | 66 | 0.00 | 0.33 | 0.00 | 0.03 | — | — | 0.25 | — | — | 0.17 | — | — | — | 9.30 |
| `2L2W` | 24 | 0.02 | 0.26 | 0.00 | 1.49 | 2,009.01 | 2.98 | 0.19 | 0.22 | 0.16 | 0.17 | 1.22 | 0.49 | 0.11 | 2,017.40 |
| `4L2W` | 25 | 0.02 | 1.41 | 0.00 | 0.64 | 1,944.01 | 3.56 | 0.27 | 0.50 | 0.34 | 0.21 | 2.47 | 1.93 | 0.13 | 1,957.58 |
| `4L4W` | 24 | 0.01 | 0.98 | 0.00 | 0.89 | 2,074.94 | 3.35 | 0.22 | 0.43 | 0.30 | 0.18 | 2.15 | 1.73 | 0.11 | 2,087.19 |

### Run-Level Pipeline Totals (`20 s` Window) & Post-Exit Inventories (Diagnostic `bench` Build)

| Arm | TPS (mean) | P50 / P99 / P99.9 / Max (ms) | `admStop` total (ms / n) | `stopAdm` total (ms / n) | `flush_wait_state_lock` (ms / n) | `flush_build_sst` (ms / n) | `archive_total` (ms / n) | `SST`* | `remW`* | `archWal`* | `archSeal`* |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1L1W` | 201,473.3 | 4.33 / 13.47 / 22.49 / 1,108.99 | 204.7 / 22.0 | 35.21 / 22.0 | 1,718.1 / 45.0 | 10,179.1 / 23.0 | 7,828.2 / 23.0 | 103.0 | 0.0 | 28.0 | 28.0 |
| `2L2W` | 58,311.3 | 3.01 / 9.77 / 2,299.50 / 2,338.52 | **16,139.2** / 8.0 | 8.10 / 8.0 | 12,481.7 / 14.3 | 2,413.9 / 7.0 | 2,668.4 / 15.3 | 28.3 | 6.0 | 17.7 | 17.7 |
| `4L2W` | 58,252.4 | 2.87 / 11.69 / 2,124.89 / 2,215.57 | **16,313.2** / 8.3 | 14.84 / 8.3 | 9,436.4 / 15.3 | 2,420.1 / 8.0 | 2,827.0 / 35.3 | 25.0 | 13.3 | 39.7 | 39.7 |
| `4L4W` | 47,110.3 | 3.20 / 19.18 / 2,206.24 / 2,238.19 | **16,697.6** / 8.0 | 7.15 / 8.0 | 3,664.4 / 14.0 | 2,036.6 / 7.0 | 2,680.0 / 32.0 | 17.7 | 14.7 | 37.0 | 37.0 |

\* *Post-exit on-disk inventories:* `SST`, `remW`, `archWal`, and `archSeal` are counted after the benchmark process exits (not strictly inside the `20 s` measurement window). `SST` (`sst_count`) reflects remaining `.sst` files after leveled compaction, distinct from the in-window `flush_build_sst` count (`7.0`, `8.0`, `7.0` on Multi-Lane). `runs.csv` separates `archived_wal_files` (`*.wal`) and `archived_seal_files` (`*.seal`) cleanly and uses lane-parity directory selection in `audit_storage`.

## Measurement Caveats & Provenance

1. **Diagnostic `bench` build:** All runs use `--features bench` for phase attribution; do not report these throughput/latency figures as unprofiled scores.
2. **Cross-window events:** All `139` captured events are retained in `rotation_events.csv`; the `7/73` Multi-Lane events that straddled the `20 s` window boundary are flagged `strictly_in_window=False` and excluded from the per-event breakdown table.
3. **Interior-window telemetry rate ratios in `runs.csv`:** `worker_cpu_us_per_op`, `tokio_cpu_us_per_op`, `other_cpu_us_per_op`, `agg_bytes_per_op`, `agg_iops_per_op`, and `device_wa` divide interior-window (`~19 s`) rates by full-window (`20 s`) `tps` and can be biased by multi-second stalls. None of the rotation phase attribution numbers rely on those columns.

## Recommended Next Steps

Proceed directly to **Multi-Lane Background Incremental Sealing** across three PRs (no further attribution runs needed):

1. **PR 1 — Per-Lane Incremental Seal State:** Reuse single-lane `V8IncrementalSeal` primitives with independent per-lane progress, digests, and resource budgets.
2. **PR 2 — Parallel Background Scanning & Rotation Handover:** Scan lanes concurrently in the background (avoiding a single `~114 MiB/s` serial bottleneck), process only the remaining tail synchronously during rotation while retaining full-scan fallback, and cover crash recovery and resource release.
3. **PR 3 — Z3 Full-Production-Pipeline Verification:** Re-run the Z3 full production pipeline (with aligned telemetry/operation intervals) against these acceptance targets before revisiting production defaults:
   - Incremental seal hit rate **`>= 99%`**.
   - Median rotation pause **`<= 15 ms`**.
   - Non-growing background scan backlog under sustained writes.
   - Verify whether **`350k–400k` TPS** is recovered.
