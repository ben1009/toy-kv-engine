# RFC 041 M2 Z3 Incremental Sealing ON/OFF A/B & CPU Profile

This 22-run same-host Z3 Dual-SSD experiment measures the exact throughput, CPU, I/O, and
rotation-latency impact of V8 background incremental sealing (`TOYKV_PITR_V8_INCREMENTAL_SEAL=1` vs
`0`), followed by separate `perf record` CPU profiles of `v8-inc-seal` and `v8-inc-aux` threads.

- **Single commit**: `62c449a1ea34ded19c4cca9ea5470214084ca307` (PR #990 squash-merged `main`,
  including PR #989 compaction-lock optimization).
- **Uninstrumented Release A/B (Phases 1–3, 20 runs)**: `--no-default-features`, toggling only
  `TOYKV_PITR_V8_INCREMENTAL_SEAL=1` (`inc_on`) vs `0` (`inc_off`) on the same `release` binary.
- **Diagnostic `perf record` CPU Profile (Phase 4, 2 runs)**: `--no-default-features` built with
  debuginfo and frame pointers (`CARGO_PROFILE_RELEASE_DEBUG=true`,
  `RUSTFLAGS="-C force-frame-pointers=yes"`). Phase 4 is diagnostic only and strictly separated
  from uninstrumented Release throughput scores.

## Headline Findings

1. **Incremental sealing explains ~85.2% of the `399,113 → 351,081.0 TPS` gap vs the `#973` `4L2W` baseline (`E`, 0 rotations)**:
   Turning `TOYKV_PITR_V8_INCREMENTAL_SEAL=0` increases `E` TPS from **`351,081.0 → 392,015.2`**
   (**+11.67%**, 4/4 wins, peaking at `399,560.3 TPS`), recovering **`+40,934.2`** of the
   `48,032.0 TPS` difference relative to the `#973` `4L2W` baseline (`~85.2%`). It also cuts process
   CPU/op by **−21.88%** (`34.34 → 26.83 µs/op`), cuts P99 by **−7.37%** (`5.10 → 4.72 ms`), and
   drops NVMe read traffic from **`922.31 MiB/s` (`2,754.8 B/op`) to `0.00 MiB/s` (`0.0 B/op`)**.
2. **Disabling incremental sealing is NOT viable for multi-rotation workloads**:
   In `E_20s` (`1 GiB`/lane, `none`, `20 s`) and `D_ext` (`1 GiB`/lane, `leveled`, `45 s`),
   `inc_off` hits synchronous rotation ReadAndHash stalls of **30.9–33.5 s**, collapsing TPS by
   **−87.69%** (`296,074 → 36,434 TPS`) in `E_20s` and **−77.73%** (`272,179 → 60,617 TPS`) in
   `D_ext`. Therefore, we must **optimize** `v8-inc-seal` and `v8-inc-aux` rather than disable them.
3. **Separate `perf` CPU profile (`211K` samples, `0` lost samples) pinpoints the incremental sealing CPU breakdown**:
   In the Phase 4 `perf` profile runs (`E_20s` and `D_20s`), `v8-inc-seal` + `v8-inc-aux` account
   for **`13.90–14.06%`** of **total process CPU**. Across the uninstrumented Release arms, the
   same two thread groups consume `6.16–6.30 µs/op` (**`10.7–13.5%`** of 16-vCPU host capacity):
   - **`blake3`** (`_blake3_hash_many_avx512` + `_blake3_compress_in_place_avx512`): **3.73–3.81%**
     of process CPU (`30.1–30.3%` of `inc_seal`, `13.8–15.2%` of `inc_aux`) — recomputing
     `entry_digest_one_shot` that foreground writers already computed.
   - **`sha256`** (`sha2::sha256::x86::digest_blocks`): **3.69–3.72%** of process CPU
     (`16.8–17.5%` of `inc_seal`, `62.1–62.6%` of `inc_aux`).
   - **`frame_decode_crc32`** (`decode_frame_structural_ref` + `update_fast_16` +
     `pclmulqdq::calculate`): **2.20–2.24%** of process CPU (`18.4–18.7%` of `inc_seal`,
     `5.7%` of `inc_aux`).
   - **`kernel_init_pages` (page-cache readahead) + NVMe read amplification**: `inc_seal` issues
     `471.9–606.0 MiB/s` `rchar` reads that cause **`745.0–916.5 MiB/s`** of physical NVMe reads
     (**1.51–1.58×** read amplification). In `perf_report_{E,D}_20s_inc_seal.txt`, the measured
     `kernel_init_pages` samples (**0.55–0.56%** of total process CPU; `0.53–0.54%` via
     `filemap_alloc_folio_noprof` → `page_cache_ra_order`) are **Linux page-cache readahead folio
     allocations** triggered by those reads. Separately, `release_reader()` also drops and
     reallocates its user-space read buffer on idle polls, and any CPU benefit from retaining that
     user-space buffer is **unmeasured** by these `kernel_init_pages` samples. By comparison, the
     background archiver (`other` group) reads `465–470 MiB/s` `rchar` with only `1.4–1.7 MiB/s`
     physical `read_bytes` (`~0.3%` miss rate) via the Linux page cache.

## 1. Environment, Builds, and Verification

| Parameter | Value |
| --- | --- |
| Source commit | `62c449a1ea34ded19c4cca9ea5470214084ca307` (PR #990 squash-merged) |
| CLI patch | `main-prod-pipeline-cli.patch` (SHA-256 `9563f919317440c9084243ebd276a673efbed739db7edfb642f3ea912c3f9133`) |
| Compiler (builds) | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` (per `builds.json`; host default outside repo pin was `rustc 1.101.0 (4fe83d837 2026-12-22)` per `host-metadata.json`) |
| `release` binary | `--no-default-features`, SHA-256 `8047683e4368f26670e7e645afb48885879f9ee8f797c1e0ed1665c525a15990` (48.00 s) |
| `profile` binary | `--no-default-features` + `CARGO_PROFILE_RELEASE_DEBUG=true` + `RUSTFLAGS="-C force-frame-pointers=yes"`, SHA-256 `520a19f3c80ed13bf69c33bd73e0a619f57013413b5886752484b79f393e788a` (64.30 s) |
| Machine type | `z3-highmem-16-highlssd` (`us-east1-b`, verified via guest metadata) |
| CPU / kernel / perf | 16 vCPU (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), affinity `0..15`, kernel `7.0.0-1022-gcp`, `perf version 7.0.14` |
| Storage | Dual independent 2.9 TiB NVMe Local SSDs (`/dev/nvme1n1 -> /mnt/ssd0`, `/dev/nvme2n1 -> /mnt/ssd1`, `ext4 rw,noatime`, no RAID, `st_dev` `66309` / `66310`) |
| Fixed WAL topology | `4L2W`, `W/lane=256`, `W_total=1024`, `P=4`, `tokio_threads=10`, `C=1024`, 1 KiB values, H4 off |
| Production defaults | Unchanged (`1L1W`, H4 disabled, incremental sealing enabled) |
| Local archive SHA-256 | `bf687af60c3f408f318f6e79e829a9865bf4d10628a18f866df95415b6bd042a` (`z3-inc-seal-ab-profile.tgz`) |

### Upfront `fio` Gate (Passed)

| Device | Write BW (MiB/s) | Write IOPS | Write clat mean / P99 (µs) | `fdatasync` mean / P99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| `ssd0` (`nvme1n1`) | 1,303.96 | 83,453.3 | 29.56 / 54.53 | 17.79 / 122.37 |
| `ssd1` (`nvme2n1`) | 1,371.62 | 87,783.5 | 30.61 / 57.09 | 14.31 / 105.98 |

Bandwidth asymmetry: **4.93%** (`<= 15%`), `fdatasync` mean: `17.79 / 14.31 µs` (`<= 40 µs`),
write BW: `>= 1,000 MiB/s` on both devices.

## 2. Uninstrumented Release ON/OFF A/B Results (Phases 1–3, 20 Runs)

| Arm | Mode | TPS | CPU/op (µs) | Worker / Tokio / Seal / Aux (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | NVMe Read (MiB/s / B/op) | Write B/op | ArchW / RemWAL / SST |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `E` (2s, 4 pairs) | `inc_on` | 351,081.0 | 34.34 | 4.71 / 21.82 / 4.84 / 1.32 | 2.79 | 5.10 | 6.89 | 8.82 | 922.31 / 2,754.8 | 3,745.9 | 0.0 / 4.0 / 0.0 |
| `E` (2s, 4 pairs) | `inc_off` | **392,015.2** | **26.83** | 4.53 / 21.29 / 0.00 / 0.00 | 2.50 | 4.72 | 6.78 | 9.16 | **0.00 / 0.0** | 3,919.1 | 0.0 / 4.0 / 0.0 |
| `E_20s` (20s, 3 pairs) | `inc_on` | **296,074.1** | 40.56 | 5.00 / 25.03 / 4.90 / 1.37 | 3.17 | 7.11 | 16.08 | 176.13 | 802.20 / 2,841.1 | 6,248.9 | 10.3 / 8.0 / 2.0 |
| `E_20s` (20s, 3 pairs) | `inc_off` | 36,433.5 | 50.12 | 3.46 / 39.90 / 0.00 / 0.00 | 2.54 | 4.88 | 32,438.25 | 32,440.51 | 104.80 / 3,033.3 | 2,999.2 | 1.0 / 8.0 / 0.0 |
| `D_ext` (45s, 3 pairs) | `inc_on` | **272,179.3** | 43.99 | 5.17 / 27.46 / 4.93 / 1.37 | 3.40 | 7.76 | 55.22 | 177.09 | 751.35 / 2,894.6 | 6,758.7 | 22.7 / 8.0 / 6.0 |
| `D_ext` (45s, 3 pairs) | `inc_off` | 60,617.4 | 43.97 | 4.56 / 35.46 / 0.00 / 0.00 | 2.65 | 6.09 | 8.33 | 33,118.66 | 104.66 / 1,810.5 | 6,021.3 | 5.0 / 8.0 / 1.0 |

Note on `E_20s`: because `write-perf` enforces `--pitr-max-segment-bytes <= 1 GiB`, `E_20s` used
`1 GiB`/lane (`4 GiB` active WAL across 4 lanes), so it completed rotations during the 20 s window
(`arch=10.3` in `inc_on`, `arch=1.0` in `inc_off`). Only `E` (`2 s`, `arch=0.0`, `rem=4.0`) was
strictly rotation-free.

### Paired Mean Deltas (`inc_off` vs `inc_on`)

| Arm | TPS (wins) | CPU/op | P99 | Max latency |
| --- | ---: | ---: | ---: | ---: |
| `E` (0 rotations) | **+11.67%** (`4/4`) | **−21.88%** | **−7.37%** | +4.64% |
| `E_20s` (with rotations) | **−87.69%** (`0/3`) | +23.58% | −31.35% | +18,330.75% |
| `D_ext` (full pipeline) | **−77.73%** (`0/3`) | −0.05% | −21.61% | +18,608.45% |

### Per-Round `E` Pairs (Rotation-Free `#973` Parity)

| Round | TPS (`inc_on` → `inc_off`) | CPU/op (µs) (`inc_on` → `inc_off`) | P99 (ms) (`inc_on` → `inc_off`) | Max (ms) (`inc_on` → `inc_off`) |
| --- | ---: | ---: | ---: | ---: |
| `r1` | 347,970.0 → 397,089.5 (+14.12%) | 34.26 → 26.44 (−22.82%) | 5.06 → 4.58 | 8.29 → 9.35 |
| `r2` | 354,199.3 → 399,560.3 (+12.81%) | 34.23 → 26.41 (−22.84%) | 4.85 → 4.64 | 8.24 → 9.24 |
| `r3` | 353,982.0 → 384,457.5 (+8.61%) | 34.19 → 27.20 (−20.43%) | 5.23 → 4.94 | 9.97 → 8.84 |
| `r4` | 348,172.7 → 386,953.6 (+11.14%) | 34.69 → 27.26 (−21.42%) | 5.25 → 4.71 | 8.78 → 9.21 |

### Per-Thread-Group Telemetry (`inc_on`, Release Means)

| Arm | Group | Max Threads | CPU% (µs/op) | `rchar` (MiB/s) | `read_bytes` (MiB/s) | `syscr`/s | `vol_cs`/s | `nonvol_cs`/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `E` | `inc_seal` | 4.0 | 170.0% (4.84) | **606.0** | **916.5** | 10,043.8 | 14,658.8 | 6,624.7 |
| `E` | `inc_aux` | 4.0 | 46.2% (1.32) | 0.0 | 0.0 | 0.0 | 12,244.2 | 2,230.2 |
| `E` | `worker` | 2.0 | 165.5% (4.71) | 0.1 | 0.0 | 8,717.0 | 19,962.0 | 17,334.8 |
| `E` | `tokio` | 12.0 | 766.2% (21.82) | 0.0 | 0.0 | 0.0 | 125,953.5 | 32,271.3 |
| `E_20s` | `inc_seal` | 4.0 | 145.0% (4.90) | **512.8** | **795.8** | 8,641.7 | 12,564.8 | 6,206.8 |
| `E_20s` | `inc_aux` | 4.0 | 40.5% (1.37) | 0.0 | 0.0 | 0.0 | 9,858.1 | 1,978.4 |
| `E_20s` | `other` | 231.3 | 111.0% (3.75) | 465.0 | 1.4 | 920.3 | 47,328.9 | 6,525.6 |
| `D_ext` | `inc_seal` | 4.0 | 134.3% (4.93) | **471.9** | **745.0** | 8,115.4 | 11,861.1 | 5,809.2 |
| `D_ext` | `inc_aux` | 4.0 | 37.3% (1.37) | 0.0 | 0.0 | 0.0 | 8,971.2 | 1,830.3 |
| `D_ext` | `other` | 255.7 | 124.5% (4.57) | 470.3 | 1.7 | 931.3 | 51,509.2 | 6,488.9 |

Every `inc_off` run recorded `inc_seal_threads_max = 0` and `inc_aux_threads_max = 0`. Every
`inc_on` run recorded `inc_seal_threads_max = 4` and `inc_aux_threads_max = 4`.

## 3. Diagnostic `perf` CPU Profile (Phase 4, 2 Runs, `211K` Samples, `0` Lost)

Both runs used the `profile` binary (`--no-default-features` + debuginfo + frame pointers) with
`perf record -F 999 -g --call-graph fp` attached strictly during the steady measurement window.
Percentages are shares of **entire process CPU** (with share of the thread group in parentheses):

### `E_20s` (`274,927.8 TPS`, `43.17 µs/op`, `inc_seal=137.95%`, `inc_aux=36.51%`)

| Category | `v8-inc-seal` (11.08% proc) | `v8-inc-aux` (2.82% proc) | Combined (13.90% proc) |
| --- | ---: | ---: | ---: |
| `blake3` | **3.34%** (30.1%) | 0.39% (13.8%) | **3.73%** |
| `sha256` | **1.94%** (17.5%) | **1.75%** (62.1%) | **3.69%** |
| `frame_decode_crc32` | **2.04%** (18.4%) | 0.16% (5.7%) | **2.20%** |
| `other` (incl. `kernel_init_pages` 0.56%) | 3.05% (27.5%) | 0.41% (14.5%) | 3.46% |
| `wal_read_vfs_io` | 0.41% (3.7%) | 0.00% (0.0%) | 0.41% |
| `futex_poll_sched` | 0.18% (1.6%) | 0.10% (3.5%) | 0.28% |
| `alloc_drop` | 0.07% (0.6%) | 0.01% (0.4%) | 0.08% |
| `entry_header_validate` | 0.05% (0.5%) | 0.00% (0.0%) | 0.05% |

### `D_20s` (`279,281.0 TPS`, `42.38 µs/op`, `inc_seal=138.40%`, `inc_aux=37.94%`)

| Category | `v8-inc-seal` (11.09% proc) | `v8-inc-aux` (2.97% proc) | Combined (14.06% proc) |
| --- | ---: | ---: | ---: |
| `blake3` | **3.36%** (30.3%) | 0.45% (15.2%) | **3.81%** |
| `sha256` | **1.86%** (16.8%) | **1.86%** (62.6%) | **3.72%** |
| `frame_decode_crc32` | **2.07%** (18.7%) | 0.17% (5.7%) | **2.24%** |
| `other` (incl. `kernel_init_pages` 0.55%) | 3.13% (28.2%) | 0.37% (12.5%) | 3.50% |
| `wal_read_vfs_io` | 0.34% (3.1%) | 0.00% (0.0%) | 0.34% |
| `futex_poll_sched` | 0.20% (1.8%) | 0.12% (4.0%) | 0.32% |
| `alloc_drop` | 0.08% (0.7%) | 0.00% (0.0%) | 0.08% |
| `entry_header_validate` | 0.05% (0.5%) | 0.00% (0.0%) | 0.05% |

### Top Symbols (`E_20s`, full reports in `perf_report_*.txt`)

- **`v8-inc-seal`**: `_blake3_hash_many_avx512` (2.10%), `sha2::sha256::x86::digest_blocks` (1.93%),
  `decode_frame_structural_ref` (0.98%), `_blake3_compress_in_place_avx512` (0.98%),
  `crc32fast::baseline::update_fast_16` (0.59%), `kernel_init_pages` (0.56%),
  `_raw_spin_unlock_irqrestore` (0.42%), `crc32fast::specialized::pclmulqdq::calculate` (0.38%).
- **`v8-inc-aux`**: `sha2::sha256::x86::digest_blocks` (1.75%), `_blake3_hash_many_avx512` (0.27%),
  `finish_task_switch.isra.0` (0.22%), `_raw_spin_unlock_irqrestore` (0.11%),
  `_blake3_compress_in_place_avx512` (0.10%), `decode_frame_structural_ref` (0.06%).

## 4. Methodology & Operational Notes

- **`E_20s` segment cap fix & resume**: The initial invocation of `run_z3_inc_seal_ab_profile.py`
  completed Phase 1 (runs 1–8/22, `E`) cleanly and then failed on run 9 because `E_20s` passed
  `4 GiB` while `write-perf` enforces `--pitr-max-segment-bytes <= 1 GiB` (`1073741824`). The failed
  empty directory was removed, `E_20s` was updated to `1 GiB`/lane (`4 GiB` total across 4 lanes),
  and the remaining 14 runs (Phases 2–4) were completed via the archived
  [`resume_inc_seal_remaining_14.py`](./resume_inc_seal_remaining_14.py) reusing the already-built
  `release` and `profile` binaries from `builds.json`.
- **`perf_report_all` skipped**: After `perf_report_{E,D}_20s_{inc_seal,inc_aux}.txt` completed
  with full demangled Rust call graphs (`211K` samples, `0` lost), the redundant full-process
  `perf_report_*_all.txt` step was stopped to finish cleanly before the VM's 45-minute auto-delete
  deadline. Raw `perf.data` files are omitted from git; trimmed top-220-line reports and
  `perf_summary.json` are archived here.
- **Mid-window sampling normalization**: Per-thread CPU, `/proc/<pid>/task/<tid>/io`, and
  `/proc/diskstats` metrics divide mid-window rates by full-run `ops_per_sec` and are estimates
  (especially for `E`, which uses `0 s` warmup and `2 s` measure to match `#973`).
- **Post-experiment runner hardening**: All archived raw and summary data files (`runs.csv`,
  `thread_telemetry.csv`, `perf_summary.json`, `plan.json`, `summary.json`, `remote-exit.json`,
  `fio_summary.json`, `builds.json`, `host-metadata.json`, `perf_report_*.txt`) are preserved
  unmodified from the completed Z3 run. Follow-up fixes to `run_z3_inc_seal_ab_profile.py` and
  `resume_inc_seal_remaining_14.py` — updating the Phase 2 `E_20s` docstring/comment to `1 GiB`
  with rotations, failing closed on failed or zero-sample per-group `perf report` output,
  validating 5-group thread telemetry completeness on resume, and restoring completed
  `perf_summary` entries from `run-metadata.json` — were applied **after** the experiment
  completed without re-running Z3.
- **Cleanup**: All 5 Terraform-managed resources (VM, boot disk, `/32` SSH firewall, isolated VPC,
  and subnet) were destroyed and confirmed absent (`[]`) across all 6 `gcloud` resource checks.

## 5. Optimization Plan & Cost Envelope

### Primary Direction — Lightweight Sealing & Logical Anchor / Archive Decoupling

Prioritize evaluating an architectural refactor (tracked in follow-up RFC 042) that decouples
rotation-time **logical sealing** from background **physical archival**:

- **Rotation-time logical seal (O(1))**: Derive a domain-separated RFC 026 logical anchor from
  the already-durable terminal `FRONTIER` and worker-maintained scalar bounds, removing active-phase
  `v8-inc-seal`/`v8-inc-aux` threads, active WAL re-reads, and local `.seal` staging from the
  write/rotation critical path.
- **Background archival**: Compute physical `wal_digest` (`SHA-256`) and archive verification/index
  metadata in a streaming pass over the sealed WAL from the Linux page cache (where the background
  archiver already observed `~0.3%` miss rate / `1.4–1.7 MiB/s` physical reads in this run).

### Fallback / Alternative — Incremental Scanner Optimizations

Retain the targeted scanner optimizations below as fallbacks/alternatives for eager-sealing or
legacy compatibility paths:

| Priority | Focus Area | Evidence in This Run | Proposed Change |
| --- | --- | --- | --- |
| **F0** | Foreground digest / metadata reuse (`blake3` + `decode`) | **`3.73–3.81%`** proc CPU in `blake3` (`entry_digest_one_shot`) + **`2.20–2.24%`** in `decode_frame_structural_ref` + CRC32 | Forward verified per-ticket `(commit_ts, recorded_at, record_len, batch_digest)` metadata (or packed-frame digests) from the WAL worker's in-memory commit path to the incremental seal builder so active-segment sealing avoids re-decoding & re-BLAKE3ing durable frames (keeping strict on-disk verification for crash recovery / sealed archive objects). |
| **F1** | WAL re-reads & page-cache readahead (`kernel_init_pages`) | **`745–916.5 MiB/s`** physical NVMe reads (**1.51–1.58×** vs `rchar`) + **`0.55–0.56%`** proc CPU in `kernel_init_pages` (`0.53–0.54%` via `filemap_alloc_folio_noprof` → `page_cache_ra_order`) | (a) Investigate why `inc_seal` generates `1.51–1.58×` physical NVMe read amplification and page-cache readahead folio allocations while the background archiver hits `~99.7%` page cache; (b) separately consider retaining the user-space read buffer across idle polls in `release_reader()` (user-buffer allocation cost is **unmeasured** by these `kernel_init_pages` samples). |
| **F2** | `sha256` physical WAL digest | **`3.69–3.72%`** proc CPU (`sha2::sha256::x86::digest_blocks`) | Compute physical SHA-256 incrementally over the already-resident encoded write buffers in the WAL worker (or verify whether hardware `SHA-NI` is enabled — `sha2::sha256::x86::digest_blocks` is already used; feeding it from memory avoids re-reading from NVMe). |
| **F3** | `crc32fast` SIMD path | `update_fast_16` (`0.59%`) exceeds `pclmulqdq::calculate` (`0.38%`) | Check why `crc32fast` spends more time in `baseline::update_fast_16` than `pclmulqdq::calculate` (likely short unaligned slices or feature dispatch). |
| **F4** | Background polling / wakeup | `futex_poll_sched` is only `0.28–0.32%` proc CPU, `vol_cs` `~12–15k/s` on `inc_seal` and `~9–12k/s` on `inc_aux` | Secondary to F0–F2; batch wakeups when accumulating larger chunks (e.g., `256 KiB`–`1 MiB`) rather than every `1 ms` idle poll or tiny tail advance. |

### Observed Cost Envelope (Not a Deterministic Forecast)

- **`v8-inc-seal` + `v8-inc-aux` CPU**: `13.90–14.06%` of total process CPU in the Phase 4 `perf`
  profile runs; `6.16–6.30 µs/op` (`10.7–13.5%` of 16-vCPU host capacity) across the Release arms.
- **NVMe read traffic (`inc_on`)**: `745.0–916.5 MiB/s` attributed to `inc_seal` (`751.35–922.31
  MiB/s` aggregate device reads across `D_ext`, `E_20s`, and `E`).
- **Observed `inc_off` vs `inc_on` delta on rotation-free `E`**: `+40,934.2 TPS` (`+11.67%`, 4/4
  wins), `−21.88%` process CPU/op.

Actual CPU, I/O, and throughput changes depend on the chosen architecture (for example, where
physical `SHA-256` and integrity verification execute) and must be verified with follow-up same-host
A/B measurements.
