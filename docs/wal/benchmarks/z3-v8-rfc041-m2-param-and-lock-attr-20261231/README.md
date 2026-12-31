# RFC 041 M2 Z3 Parameter Sweep & Lock Holder Attribution

This 28-run same-host Z3 Dual-SSD experiment answers two open questions from
[PR #985](https://github.com/ben1009/toy-kv-engine/pull/985):

1. **Throughput gap (`399,113 → ~240k TPS`)**: Measured with **25 uninstrumented Release runs**
   (`--no-default-features`, Phases 1–2) sweeping segment, SST, memtable, spool, and compaction
   parameters plus a `#973` parity control arm (`E`).
2. **~1 s tail latency stall**: Measured separately with **3 `release + bench` diagnostic runs**
   (`--no-default-features --features bench`, Phase 3) using the lock-holder attribution added in
   [PR #987](https://github.com/ben1009/toy-kv-engine/pull/987). Phase 3 is **diagnostic only** and
   is kept strictly separate from unprofiled Release throughput tables.

## Headline Findings

- **Parameter sweep (Release, 4L2W, C=1024, 1 KiB)**: Aggressive small capacities in Arm `A`
  (`64 MiB` seg/lane, `32 MiB` SST, memtable limit `4`, spool `2 GiB`) account for a **−19.3%**
  drop relative to Arm `D` (`1 GiB / 2 GiB / 8 / 20 GiB`) and **−31.4%** relative to Arm `E`
  (`#973` parity: `none`, `ssd0`, 2 s). Scaling from `A → D` increases TPS by **+23.86%** (4/4
  rounds), lowers CPU/op by **−13.18%**, lowers device bytes/op by **−17.47%**, and cuts mean max
  latency by **−80.03%** (`886.8 → 176.2 ms`). However, `D` drops from `297,417 TPS` (20 s) to
  `275,241 TPS` (45 s `D_ext`), so background maintenance cost remains non-trivial and default
  capacities should not be raised yet.
- **Observational throughput breakdown & incremental sealing CPU**: Comparing the historical
  `#973` H4-OFF `4L2W` baseline (`399,113 TPS`, `26.43 µs/op`, `6.1 ms` max) against this matrix
  gives an **observational** (not yet single-variable causal) three-step gap:
  `399,113 → 350,190` (`−48,923`, `E`), `350,190 → 297,417` (`−52,773`, `D`), and
  `297,417 → 240,153` (`−57,264`, `A`). In Arm `E` (`compaction=none`, `0` rotations in 2 s),
  process CPU/op rises by **`+8.09 µs/op`** (`26.43 → 34.52 µs/op`), and the 8 background
  incremental sealing threads (`v8-inc-*`) consume an estimated **`6.02 µs/op` (~210.8% CPU)** —
  equivalent to **~74%** of that CPU/op delta. A same-version incremental-sealing ON/OFF A/B test
  is still required before attributing the full `−49k TPS` gap to incremental sealing.
- **~1 s tail-latency stall — `compaction_publish` confirmed; hashing is primary suspect**:
  In `F_diag`, the stall is **not** `sync_archive_under_barrier` (`0` segments, `0.00 ms` across
  all 3 runs) and **not** `pitr_archive_lock_wait` (`0.00 ms`). It is proven that
  **`compaction_publish` holds `state_lock` exclusively for `449–1,109.71 ms`**, stalling
  `bg_archive_commit` / `rotate_multi_lane` / `maintenance_background` (which already hold
  `pitr_barrier_lock`) and cascading into `719–844 ms` foreground `rotate_multi_lane` waits and
  `783–940 ms` `flush_phase3_publish` waits. The **primary suspect** inside `compaction_publish`
  is `hash_immutable_file_metadata(...)`
  ([`kv-engine/src/compact.rs:2199`](../../../../kv-engine/src/compact.rs)), which reads and
  SHA-256 hashes newly compacted SST files while holding `state_lock`. Because individual sub-steps
  inside `compaction_publish` (hashing, `sync_dir()`, manifest persistence) were not separately
  timed, this attribution should be confirmed via A/B after moving hashing outside `state_lock`.
  Likewise, `C_ext` (uninstrumented Release) has no lock-attribution trace, so linking its
  **3,549.1 ms** peak spike to `compaction_publish` remains a hypothesis to verify in that A/B.

## 1. Environment, Build, and Verification

| Parameter | Value |
| --- | --- |
| Source commit | `3dcf9abcba8cbab4165ae849256303ca05a29a27` (PR #987 squash-merged) |
| CLI patch | `main-prod-pipeline-cli.patch` (SHA-256 `9563f919317440c9084243ebd276a673efbed739db7edfb642f3ea912c3f9133`) |
| Compiler (builds) | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` (per `builds.json`; host default outside repo pin was `rustc 1.101.0 (4fe83d837 2026-12-22)` per `host-metadata.json`) |
| Release binary | `--no-default-features`, SHA-256 `d4f792a71ea19aa4d17479765cefe6eb7fd616ff041914193776125f05050581` (48.19 s) |
| Bench binary | `--no-default-features --features bench`, SHA-256 `e8b609cc75e6f2418247f805581f0523c27367468f9063bd4e4404bcd1cdb848` (43.42 s) |
| Machine type | `z3-highmem-16-highlssd` (`us-east1-b`, verified via guest metadata) |
| CPU | 16 vCPU (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), affinity `0..15` |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Dual independent 2.9 TiB NVMe Local SSDs (`/dev/nvme1n1 -> /mnt/ssd0`, `/dev/nvme2n1 -> /mnt/ssd1`, `ext4 rw,noatime`, no RAID) |
| Fixed WAL topology | `4L2W`, `W/lane=256`, `W_total=1024`, `P=4`, `tokio_threads=10`, `C=1024`, 1 KiB values, H4 off |
| Production defaults | Unchanged (`1L1W`, H4 disabled) |
| Local archive SHA-256 | `a13e85b95a001eebb148e4735616bd4a843a0aae3eb6bb18c097bf288e29849b` (`z3-m2-param-and-lock-attr.tgz`) |

### Upfront `fio` Gate (Passed)

| Device | Write BW | Write IOPS | Write clat mean / P99 | `fdatasync` mean / P99 | Threshold |
| --- | ---: | ---: | ---: | ---: | --- |
| `/dev/nvme1n1` (`ssd0`) | 1,302.66 MiB/s | 83,370.1 | 30.13 / 57.09 µs | 17.25 / 119.30 µs | BW ≥ 1,000 MiB/s, `fdatasync` ≤ 40 µs |
| `/dev/nvme2n1` (`ssd1`) | 1,312.26 MiB/s | 83,984.4 | 29.78 / 56.06 µs | 17.27 / 124.42 µs | BW diff 0.73% (≤ 15%) |

## 2. Phase 1 & 2: Uninstrumented Release Results (25 Runs)

Arm definitions:
- `A`: `64 MiB` seg/lane, `32 MiB` SST, memtable limit `4`, spool `2 GiB`, `leveled`, archive `ssd1`, `3s+20s`, sample `16`
- `B`: `256 MiB` seg/lane, `128 MiB` SST, memtable limit `4`, spool `8 GiB`, `leveled`, archive `ssd1`, `3s+20s`, sample `16`
- `C`: `512 MiB` seg/lane, `256 MiB` SST, memtable limit `8`, spool `16 GiB`, `leveled`, archive `ssd1`, `3s+20s`, sample `16`
- `D`: `1 GiB` seg/lane, `2 GiB` SST, memtable limit `8`, spool `20 GiB`, `leveled`, archive `ssd1`, `3s+20s`, sample `16`
- `E`: `#973` parity control — `1 GiB` seg/lane, `2 GiB` SST, memtable limit `8`, spool `20 GiB`, `none`, archive `ssd0`, `0s+2s`, sample `10`
- `C_ext` / `D_ext`: same as `C` / `D` with `3s+45s` measurement window to force multiple rotations and compaction.

| Arm | N | Mean TPS | Median TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max mean / peak (ms) | CPU/op (µs) | Worker | Tokio | IncSeal | Other | B/op | WA | SSD0 / SSD1 % | SST | Arch WAL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 4 | 240,153 | 241,228 | 3.49 | 16.01 | 29.75 | 886.8 / 990.0 | 46.87 | 4.98 | 30.46 | 5.11 | 6.18 | 7,608 | 7.28 | 63.4 / 61.3 | 108.8 | 168.5 |
| `B` | 4 | 268,601 | 268,701 | 3.26 | 8.70 | 53.32 | 472.4 / 640.0 | 42.98 | 5.06 | 27.57 | 5.92 | 4.63 | 6,975 | 6.67 | 69.0 / 66.8 | 34.8 | 43.2 |
| `C` | 4 | 292,743 | 292,018 | 3.19 | 7.30 | 17.08 | 107.9 / 115.6 | 41.25 | 5.04 | 25.33 | 6.01 | 4.85 | 6,451 | 6.17 | 69.9 / 71.7 | 4.0 | 23.8 |
| `D` | 4 | 297,417 | 297,574 | 3.15 | 7.14 | 15.50 | 176.2 / 179.1 | 40.69 | 5.01 | 25.28 | 6.07 | 4.29 | 6,279 | 6.01 | 70.8 / 71.9 | 2.0 | 10.2 |
| `E` | 4 | 350,190 | 350,767 | 2.80 | 5.09 | 6.48 | 8.5 / 10.2 | 34.52 | 4.77 | 22.17 | 6.02 | 1.51 | 3,774 | 3.61 | 75.7 / 74.6 | 0.0 | 0.0 |
| `C_ext` | 2 | 260,799 | 260,799 | 3.26 | 8.31 | 72.11 | 2,242.5 / **3,549.1** | 43.47 | 5.07 | 27.62 | 6.01 | 4.68 | 7,010 | 6.71 | 67.0 / 64.7 | 35.0 | 44.5 |
| `D_ext` | 3 | 275,241 | 275,300 | 3.36 | 7.72 | 56.60 | 174.0 / 178.2 | 43.83 | 5.16 | 27.54 | 6.08 | 5.02 | 6,753 | 6.46 | 69.2 / 68.3 | 6.0 | 23.0 |

### Paired Per-Round Comparisons (Phase 1, 4 Counterbalanced Rounds)

| Comparison | Wins | TPS Δ (mean) | Process CPU/op Δ | Agg B/op Δ | Max Latency Δ |
| --- | ---: | ---: | ---: | ---: | ---: |
| `B` vs `A` | 4/4 | **+11.87%** | −8.30% | −8.32% | −45.80% |
| `C` vs `A` | 4/4 | **+21.91%** | −12.00% | −15.21% | −87.72% |
| `D` vs `A` | 4/4 | **+23.86%** | −13.18% | −17.47% | −80.03% |
| `E` vs `A` | 4/4 | **+45.84%** | −26.35% | −50.39% | −99.03% |
| `D` vs `E` | — | **−15.07%** | +17.88% | +66.36% | — |

### Incremental Sealing Thread CPU (`v8-inc-*`)

Every single arm spawned up to `8` `v8-inc-*` threads (`inc_seal_threads_max = 8`):

| Arm | `inc_seal_cpu_us_per_op` | Est. Total CPU % (`v8-inc-*`) | `ssd0` / `ssd1` Write MiB/s |
| --- | ---: | ---: | ---: |
| `A` | 5.11 µs/op | 122.6% | 871.0 / 871.5 |
| `B` | 5.92 µs/op | 158.9% | 838.8 / 947.9 |
| `C` | 6.01 µs/op | 176.0% | 731.0 / 1,069.9 |
| `D` | 6.07 µs/op | 180.4% | 770.6 / 1,010.4 |
| `E` | **6.02 µs/op** | **210.8%** | 643.9 / 616.6 |
| `C_ext` | 6.01 µs/op | 156.8% | 806.1 / 936.6 |
| `D_ext` | 6.08 µs/op | 167.3% | 798.5 / 974.1 |
| `F_diag` (`bench`) | 5.12 µs/op | 116.4% | 824.2 / 803.4 |

Both SSDs stayed comfortably below saturation across all arms (`61%–76%` utilization, `~1.26–1.80 GiB/s` aggregate vs `~2.61 GiB/s` combined `fio` baseline).

## 3. Phase 3: Lock Holder Attribution (`release + bench`, 3 Diagnostic Runs)

> **Diagnostic Only**: `F_diag` runs Arm `A` (`64m/32m/m4/2g/lev`, `3s+20s`) with `--features bench`
> lock-holder attribution. Its TPS (`227,126` mean / `227,228` median; P50/P99/P99.9/Max mean
> `3.69 / 15.81 / 31.16 / 880.0 ms`) is **not** an unprofiled score.

| Run | TPS | Max (ms) | `barrier_wait_max` (ms) | `archive_wait_max` (ms) | `sync_arch_cnt / ms` | `flush_wait_max` (ms) | Rotations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `p3_r1_F_diag` | 229,421 | 731.63 | 719.36 | 0.00 | 0 / 0.00 | 782.63 | 33 |
| `p3_r2_F_diag` | 224,731 | 1,033.51 | 0.00 | 0.00 | 0 / 0.00 | 0.00 | 33 |
| `p3_r3_F_diag` | 227,228 | 874.95 | 843.79 | 0.00 | 0 / 0.00 | 940.37 | 33 |

### Aggregated `lock_holder_stats` Across All 3 `F_diag` Runs

| Lock | Holder | Wait Cnt | Wait Tot (ms) | Wait Max (ms) | Hold Cnt | Hold Tot (ms) | Hold Max (ms) | SyncArch Cnt / ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `pitr_barrier_lock` | `maintenance_background` | 36 | 4,406.88 | **1,089.92** | 1,106 | 661.57 | 433.28 | 0 / 0.00 |
| `pitr_barrier_lock` | `rotate_multi_lane` | 5 | 2,012.55 | **843.79** | 102 | 3,908.76 | **1,024.71** | 0 / 0.00 |
| `pitr_barrier_lock` | `bg_archive_commit` | 1 | 0.11 | 0.11 | 398 | 2,525.19 | **1,100.58** | 0 / 0.00 |
| `state_lock` | `manifest_persist_pitr_lifecycle` | 2 | 2,188.03 | **1,098.96** | 398 | 183.35 | 10.49 | 0 / 0.00 |
| `state_lock` | `manifest_persist_active_boundary` | 3 | 1,854.08 | **1,002.78** | 99 | 54.90 | 5.93 | 0 / 0.00 |
| `state_lock` | `flush_phase3_publish` | 2 | 1,722.99 | **940.37** | 99 | 164.34 | 6.40 | 0 / 0.00 |
| `state_lock` | `reconcile_durable_obligations` | 7 | 437.20 | 433.24 | 1,481 | 21.12 | 2.50 | 0 / 0.00 |
| `state_lock` | `bg_archive_state_persist` | 1 | 1.12 | 1.12 | 398 | 141.97 | 6.99 | 0 / 0.00 |
| `state_lock` | **`compaction_publish`** | 0 | 0.00 | 0.00 | **6** | **4,635.63** | **1,109.71** | 0 / 0.00 |
| `state_lock` | `seal_rotate_multi_lane` | 0 | 0.00 | 0.00 | 99 | 1,701.92 | 29.38 | 0 / 0.00 |
| `state_lock` | `flush_phase1_select` | 0 | 0.00 | 0.00 | 99 | 0.19 | 0.01 | 0 / 0.00 |

### Worst `lock_events` Showing Exact Cross-Lock Cascade

| Round | Lock | Holder | Wait (ms) | Hold (ms) | `blocking_holder` | `other_lock_holder` |
| --- | --- | --- | ---: | ---: | --- | --- |
| `r1` | `state_lock` | `compaction_publish` | 0.00 | **1,109.71** | — | — |
| `r1` | `pitr_barrier_lock` | `bg_archive_commit` | 0.00 | **1,100.58** | — | `compaction_publish` |
| `r1` | `state_lock` | `manifest_persist_pitr_lifecycle` | **1,098.96** | 0.27 | `compaction_publish` | `bg_archive_commit` |
| `r1` | `pitr_barrier_lock` | `maintenance_background` | **1,089.92** | 0.03 | `bg_archive_commit` | `compaction_publish` |
| `r1` | `state_lock` | `flush_phase3_publish` | **782.62** | 1.10 | `compaction_publish` | `bg_archive_commit` |
| `r1` | `pitr_barrier_lock` | `rotate_multi_lane` (`rot=92`) | **719.36** | 0.00 | `bg_archive_commit` | `compaction_publish` |
| `r3` | `state_lock` | `compaction_publish` | 0.00 | **1,097.84** | — | — |
| `r3` | `pitr_barrier_lock` | `bg_archive_commit` | 0.00 | **1,089.59** | — | `compaction_publish` |
| `r3` | `state_lock` | `manifest_persist_pitr_lifecycle` | **1,089.07** | 0.30 | `compaction_publish` | `bg_archive_commit` |
| `r3` | `state_lock` | `flush_phase3_publish` | **940.37** | 1.04 | `compaction_publish` | `bg_archive_commit` |
| `r3` | `pitr_barrier_lock` | `rotate_multi_lane` (`rot=92`) | **843.79** | 17.02 | `bg_archive_commit` | `compaction_publish` |
| `r2` | `state_lock` | `compaction_publish` | 0.00 | **1,037.56** | — | — |
| `r2` | `pitr_barrier_lock` | `rotate_multi_lane` (`rot=88`) | 0.00 | **1,024.71** | — | `compaction_publish` |
| `r2` | `state_lock` | `manifest_persist_active_boundary` | **1,002.78** | 0.34 | `compaction_publish` | `rotate_multi_lane` |

### Strictly-in-Window Rotation Events (`F_diag`, 99/99 Strictly In-Window)

| Metric | Median (ms) | Max (ms) |
| --- | ---: | ---: |
| `admission_stopped_clipped_ms` | 17.25 | **1,017.33** |
| `seal_total_full_ms` | 17.25 | **1,017.33** |
| `seal_prepare_full_ms` | 7.93 | 14.54 |
| `seal_read_and_hash_full_ms` | 3.85 | 4.77 |
| `seal_stage_sidecar_full_ms` | 3.45 | 5.54 |
| `install_successor_full_ms` | 3.80 | 16.84 |

`seal_total_full_ms` hits `1,017.33 ms` in `r2` (`rot=88`) because `compaction_publish` held
`state_lock` while `rotate_multi_lane` was waiting on `manifest_persist_active_boundary` inside
the rotation scope. By contrast, flush already hashes SSTs outside `state_lock`, so
`flush_phase3_publish` max hold is only **6.40 ms**. However, sub-stages inside
`compaction_publish` (`hash_immutable_file_metadata`, `sync_dir()`, manifest persistence) were not
independently timed in this run; moving hashing outside `state_lock` and re-running the A/B will
confirm whether hashing explains the bulk of the `449–1,109.71 ms` hold.

## 4. Methodology & Operational Notes

- **Mid-window sampling normalization**: `worker_cpu_us_per_op`, `tokio_cpu_us_per_op`,
  `inc_seal_cpu_us_per_op`, `agg_bytes_per_op`, and `agg_iops_per_op` divide mid-window `/proc` and
  `/proc/diskstats` rates by full-run `ops_per_sec` and are estimates (especially for Arm `E`,
  which uses `0s` warmup and `2s` measurement to match `#973`).
- **SSH interruption & same-VM resume**: After run 20/28 completed and saved to
  `runs.partial.csv`, the SSH session dropped, causing `BrokenPipeError` on stdout print at run 21.
  No results were lost. Because `run_z3_m2_param_and_lock_attr.py` does not itself support
  `--resume`, the remaining 8 runs (Phase 2 + Phase 3) were completed detached on the same VM via
  the archived [`resume_remaining_8.py`](./resume_remaining_8.py) helper:
  - Invocation: `nohup python3 ~/resume_remaining_8.py </dev/null >~/resume.log 2>&1 &`.
  - Preservation of runs 1–20: `run_z3_m2_param_and_lock_attr.py` flushed each completed run into
    `runs.partial.csv` and per-run directories `runs/<run_id>/`. Those intermediate artifacts are
    retained in the local SHA-256-verified `.tgz` archive; the tracked report stores the merged
    28-row CSVs.
  - Binary reuse: `resume_remaining_8.py` loaded `builds.json` and reused the already-compiled
    `write-perf-release-3dcf9abc` and `write-perf-bench-3dcf9abc` binaries under `~/bench-work/bins/`
    without re-running `run_z3_m2_param_and_lock_attr.py` or rebuilding.
  - Output generation: `resume_remaining_8.py` imported `run_z3_m2_param_and_lock_attr`, skipped
    the 20 completed `run_id`s from `runs.partial.csv`, executed runs 21–28 (`p2_r1_C_ext_*`
    through `p3_r3_F_diag_*`; all Phase 3 diagnostic runs were in the remaining 8, so
    `events_out`, `holder_stats_out`, and `lock_events_out` started empty), and wrote the final
    `runs.csv`, `rotation_events.csv`, `lock_holder_stats.csv`, `lock_events.csv`, `summary.json`,
    and `remote-exit.json`.
  All 28/28 runs passed local SHA-256 and completeness checks before VM destruction.
- **Cleanup**: All Terraform-managed resources (VM, boot disk, `/32` SSH firewall, isolated VPC, and
  subnet) were destroyed and confirmed absent (`[]`) across all 6 `gcloud` resource checks.

## 5. Next Steps

1. **PR 1 — Move compaction SST metadata hashing outside `state_lock`**: Precompute
   `hash_immutable_file_metadata(...)` before acquiring `state_lock` in both
   `publish_compaction_task` (`compact.rs:2199`) and `publish_force_full_compaction_result`,
   matching the flush path.
2. **PR 2 — Z3 A/B re-test (`A`, `C_ext`, `D_ext`, `F_diag`)**: Confirm whether moving hashing
   eliminates the `449–1,109.71 ms` `compaction_publish` holds in `F_diag` and the `3,549.1 ms`
   peak spike in `C_ext` (and add sub-stage timers only if long holds remain).
3. **PR 3 — Same-version incremental-sealing ON/OFF A/B and CPU profile**: Quantify the actual
   TPS impact of the 8 `v8-inc-*` threads (`~6.02 µs/op` / ~210.8% CPU in Arm `E`) and optimize
   unnecessary scanning/polling overhead.
4. **PR 4 — Full-pipeline sustained acceptance**: Validate sustained multi-rotation throughput and
   tail latency toward the `350k TPS` target before considering any default-capacity change.
