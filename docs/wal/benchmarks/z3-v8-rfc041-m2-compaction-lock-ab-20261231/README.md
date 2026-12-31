# RFC 041 M2 Z3 Compaction-Lock A/B Verification (PR #989)

This 24-run same-host Z3 Dual-SSD A/B experiment validates
[PR #989](https://github.com/ben1009/toy-kv-engine/pull/989), which moved compaction output
directory `sync_dir()` and `hash_immutable_file_metadata(...)` outside `state_lock` for both
`publish_compaction_task` and `publish_force_full_compaction_result`, and invalidated block-cache
entries when removing orphan compaction outputs.

- **`base`**: `84656fa8d225d43a4adb8e3f53dfe16b8989b54a` (pre-PR #989 `main`, merged PR #988)
- **`cand`**: `fc75f9958a4082092f9e5ea65c25c5f51c779add` (merged PR #989 `main`)
- **Uninstrumented Release (Phases 1–2, 18 runs)**: `--no-default-features` (`A`, `C_ext`, `D_ext`).
- **Diagnostic `release + bench` (Phase 3, 6 runs)**: `--no-default-features --features bench`
  (`F_diag`, PR #987 lock holder attribution enabled). Diagnostic results are kept strictly
  separate from uninstrumented Release throughput scores.

## Acceptance Scorecard

| Criterion | Target | Observed (`base` → `cand`) | Result |
| --- | --- | --- | --- |
| `compaction_publish` max `state_lock` hold (`F_diag`) | `< 20 ms` | **`1,094.45 ms` → `5.34 ms`** (−99.51%) | PASS |
| Eliminate ~1 s+ write stalls (`A`, `C_ext`, `F_diag`) | No ~1 s+ spikes | `A` max mean `842.91 → 35.24 ms` (peak `37.77 ms`); `C_ext` max mean `3,272.92 → 173.58 ms` (peak `208.84 ms`); `F_diag` max mean `843.29 → 40.12 ms` (peak `40.38 ms`) | PASS |
| No regression in TPS / CPU/op / P99 (Release) | Neutral or better | `A` TPS **+4.35%** (3/3), CPU/op `+0.23%`, P99 `−0.31%`; `C_ext` TPS **+6.93%** (3/3), CPU/op `+0.31%`, P99 `−0.11%`; `D_ext` TPS `+0.08%` (1/3), CPU/op `+0.51%`, P99 `−0.61%` | PASS |

All three acceptance criteria pass. Notably, moving output hashing and `sync_dir()` outside
`state_lock` also confirms the PR #988 hypothesis that `C_ext`'s ~3.3–3.5 s peak tail spike was
caused by `compaction_publish` holding `state_lock`: `C_ext` max latency drops **−94.72%** while
sustained throughput increases **+6.93%** (3/3 wins).

## 1. Environment, Builds, and Verification

| Parameter | Value |
| --- | --- |
| `base` commit | `84656fa8d225d43a4adb8e3f53dfe16b8989b54a` (PR #988 squash-merged) |
| `cand` commit | `fc75f9958a4082092f9e5ea65c25c5f51c779add` (PR #989 squash-merged) |
| CLI patch | `main-prod-pipeline-cli.patch` (SHA-256 `9563f919317440c9084243ebd276a673efbed739db7edfb642f3ea912c3f9133`) |
| Compiler (builds) | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` (per `builds.json`; host default outside repo pin was `rustc 1.101.0 (4fe83d837 2026-12-22)` per `host-metadata.json`) |
| `base_release` binary | `--no-default-features`, SHA-256 `d4f792a71ea19aa4d17479765cefe6eb7fd616ff041914193776125f05050581` (47.97 s) |
| `base_bench` binary | `--no-default-features --features bench`, SHA-256 `e8b609cc75e6f2418247f805581f0523c27367468f9063bd4e4404bcd1cdb848` (43.20 s) |
| `cand_release` binary | `--no-default-features`, SHA-256 `8047683e4368f26670e7e645afb48885879f9ee8f797c1e0ed1665c525a15990` (39.55 s) |
| `cand_bench` binary | `--no-default-features --features bench`, SHA-256 `988eca5e8b913174cd9bac07e8af80336ae4c213532757ba9941c3b633f6098f` (44.18 s) |
| Machine type | `z3-highmem-16-highlssd` (`us-east1-b`, verified via guest metadata) |
| CPU | 16 vCPU (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), affinity `0..15` |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Dual independent 2.9 TiB NVMe Local SSDs (`/dev/nvme1n1 -> /mnt/ssd0`, `/dev/nvme2n1 -> /mnt/ssd1`, `ext4 rw,noatime`, no RAID, `st_dev` `66309` / `66310`) |
| Fixed WAL topology | `4L2W`, `W/lane=256`, `W_total=1024`, `P=4`, `tokio_threads=10`, `C=1024`, 1 KiB values, H4 off |
| Order | Alternating per round: `r1=(base, cand)`, `r2=(cand, base)`, `r3=(base, cand)` |
| Production defaults | Unchanged (`1L1W`, H4 disabled, existing default capacities) |
| Local archive SHA-256 | `387849b4c2f757982abdd6fe311d1fe34273cf0aa153a79d4ad10f9cedb403c1` (`z3-compaction-lock-ab.tgz`) |

### Upfront `fio` Gate (Passed)

| Device | Write BW (MiB/s) | Write IOPS | Write clat mean / P99 (µs) | `fdatasync` mean / P99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| `ssd0` (`nvme1n1`) | 1,324.46 | 84,765.4 | 32.20 / 58.11 | 14.26 / 101.89 |
| `ssd1` (`nvme2n1`) | 1,260.24 | 80,655.7 | 30.57 / 58.11 | 18.45 / 126.46 |

Bandwidth asymmetry: **4.85%** (`<= 15%`), `fdatasync` mean: `14.26 / 18.45 µs` (`<= 40 µs`),
write BW: `>= 1,000 MiB/s` on both devices.

## 2. Uninstrumented Release Results (Phases 1–2, 18 Runs)

All metrics below are means across 3 counterbalanced rounds (`r1`–`r3`), with paired `cand` vs
`base` mean percentage deltas and round win counts.

| Arm | Variant | TPS | CPU/op (µs) | Worker / Tokio / IncSeal (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | Max avg / peak (ms) | B/op | IOPS/op | SSTs | ArchW |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` (20s) | `base` | 241,537.7 | 46.81 | 5.01 / 30.42 / 5.05 | 3.49 | 15.96 | 28.78 | 842.91 / 904.34 | 7,599.1 | 0.2940 | 112.7 | 169.7 |
| `A` (20s) | `cand` | **252,038.9** | 46.91 | 5.02 / 30.37 / 5.32 | 3.53 | 15.87 | 26.66 | **35.24 / 37.77** | 7,596.1 | 0.2960 | 121.0 | 176.0 |
| `C_ext` (45s) | `base` | 251,959.3 | 43.95 | 5.11 / 27.99 / 6.03 | 3.29 | 8.37 | 74.09 | 3,272.92 / 3,465.96 | 7,122.3 | 0.2993 | 34.3 | 44.0 |
| `C_ext` (45s) | `cand` | **269,404.6** | 44.09 | 5.12 / 27.89 / 6.26 | 3.32 | 8.36 | 76.34 | **173.58 / 208.84** | 7,080.5 | 0.2977 | 36.7 | 48.0 |
| `D_ext` (45s) | `base` | 275,792.6 | 43.62 | 5.16 / 27.36 / 6.08 | 3.35 | 7.73 | 54.74 | 182.26 / 185.37 | 6,736.9 | 0.2873 | 6.0 | 23.0 |
| `D_ext` (45s) | `cand` | 275,987.4 | 43.84 | 5.13 / 27.40 / 6.29 | 3.35 | 7.68 | 49.15 | 178.79 / 183.29 | 6,744.4 | 0.2896 | 6.0 | 23.0 |

### Paired Mean Deltas (`cand` vs `base`)

| Arm | TPS (wins) | CPU/op | P99 | P99.9 | Max latency | B/op | IOPS/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | **+4.35%** (3/3) | +0.23% | −0.31% | −7.34% | **−95.81%** | −0.04% | +0.67% |
| `C_ext` | **+6.93%** (3/3) | +0.31% | −0.11% | +3.02% | **−94.72%** | −0.59% | −0.52% |
| `D_ext` | +0.08% (1/3) | +0.51% | −0.61% | −10.20% | −1.87% | +0.11% | +0.83% |

### Per-Round Release Pairs

| Arm | Round | TPS (`base` → `cand`) | Max (ms) (`base` → `cand`) | P99 (ms) (`base` → `cand`) | CPU/op (µs) (`base` → `cand`) |
| --- | --- | ---: | ---: | ---: | ---: |
| `A` | `r1` | 241,659.6 → 252,662.7 (+4.55%) | 904.34 → 34.41 (−96.20%) | 15.90 → 15.49 (−2.55%) | 46.54 → 46.70 (+0.34%) |
| `A` | `r2` | 240,903.9 → 252,191.0 (+4.69%) | 855.20 → 37.77 (−95.58%) | 15.03 → 16.17 (+7.58%) | 47.06 → 46.92 (−0.31%) |
| `A` | `r3` | 242,049.7 → 251,262.9 (+3.81%) | 769.17 → 33.53 (−95.64%) | 16.95 → 15.94 (−5.96%) | 46.82 → 47.12 (+0.65%) |
| `C_ext` | `r1` | 250,165.5 → 270,790.2 (+8.24%) | 3,192.15 → 200.92 (−93.71%) | 8.40 → 8.29 (−1.39%) | 44.23 → 43.84 (−0.86%) |
| `C_ext` | `r2` | 252,056.0 → 267,842.5 (+6.26%) | 3,465.96 → 208.84 (−93.97%) | 8.42 → 8.50 (+0.86%) | 43.85 → 44.32 (+1.07%) |
| `C_ext` | `r3` | 253,656.4 → 269,581.0 (+6.28%) | 3,160.66 → 110.99 (−96.49%) | 8.28 → 8.30 (+0.22%) | 43.78 → 44.09 (+0.71%) |
| `D_ext` | `r1` | 277,339.8 → 275,993.5 (−0.49%) | 182.61 → 173.30 (−5.10%) | 7.65 → 7.64 (−0.07%) | 43.40 → 43.87 (+1.08%) |
| `D_ext` | `r2` | 276,879.2 → 275,135.2 (−0.63%) | 185.37 → 179.78 (−3.01%) | 7.74 → 7.65 (−1.11%) | 43.38 → 44.03 (+1.50%) |
| `D_ext` | `r3` | 273,158.8 → 276,833.5 (+1.35%) | 178.80 → 183.29 (+2.51%) | 7.80 → 7.75 (−0.64%) | 44.07 → 43.61 (−1.05%) |

`D_ext` (`2 GiB` SST target) had essentially flat throughput (`+0.08%`) and max latency (`−1.87%`),
ending with `sst_count = 6.0` in all 6 runs. Because uninstrumented Release runs do not record
compaction counts and Leveled L0 compaction triggers at 4 files, final `sst_count` alone does not
prove zero compactions occurred during the run, so this arm does not establish a compaction-free
negative control.

Note on `C_ext` P99.9: although max latency dropped `−94.72%` (`3,272.92 → 173.58 ms`), `C_ext`
P99.9 rose slightly in all 3 rounds (`r1`: `74.35 → 76.92 ms`, `r2`: `74.98 → 78.37 ms`, `r3`:
`72.95 → 73.72 ms`; paired mean `+3.02%`). This is not sufficient by itself to call a regression
alongside the `+6.93%` TPS gain and max-latency drop, but should be monitored in follow-up runs.

## 3. Diagnostic Lock-Holder Attribution (`F_diag`, Phase 3, 6 Runs)

`F_diag` uses `--no-default-features --features bench` on Arm `A`'s configuration. Its throughput
and latency are diagnostic only:

- `base`: `231,369.0 TPS`, CPU/op `49.49 µs`, P99 `16.40 ms`, max avg **`843.29 ms`** (peak `1,087.18 ms`)
- `cand`: `244,090.8 TPS` (**+5.51%**, 3/3 wins), CPU/op `49.03 µs` (−0.92%), P99 `16.01 ms` (−2.42%), max avg **`40.12 ms`** (peak `40.38 ms`, **−95.06%**)

### Aggregated Lock Holder Stats Across 3 Rounds

| Lock | Holder | `base` wait (n / max ms) | `cand` wait (n / max ms) | `base` hold (n / tot / max ms) | `cand` hold (n / tot / max ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `state_lock` | **`compaction_publish`** | 0 / 0.00 | 1 / 12.29 | **6 / 4,707.87 / 1,094.45** | **6 / 12.28 / 5.34** |
| `pitr_barrier_lock` | `maintenance_background` | 40 / 24.31 | 41 / 23.68 | 1,108 / 4,815.04 / **1,094.39** | 1,192 / 232.61 / **10.32** |
| `pitr_barrier_lock` | `rotate_multi_lane` | 9 / **1,055.81** | 1 / **0.02** | 103 / 2,077.19 / 31.30 | 105 / 2,217.36 / 32.55 |
| `pitr_barrier_lock` | `bg_archive_commit` | 6 / **1,057.46** | 3 / **0.10** | 403 / 346.45 / 9.71 | 428 / 333.99 / 9.68 |
| `state_lock` | `reconcile_durable_obligations` | 11 / **1,094.32** | 5 / **1.93** | 1,481 / 19.55 / 2.42 | 1,602 / 21.31 / 1.95 |
| `state_lock` | `flush_phase1_select` | 6 / **1,044.16** | 2 / **0.32** | 101 / 0.21 / 0.02 | 105 / 0.19 / 0.01 |
| `state_lock` | `flush_phase3_publish` | 2 / **800.50** | 0 / **0.00** | 101 / 186.29 / 8.88 | 107 / 168.13 / 7.89 |
| `state_lock` | `seal_rotate_multi_lane` | 0 / 0.00 | 0 / 0.00 | 101 / 1,713.53 / 25.12 | 105 / 1,786.02 / 31.10 |
| `state_lock` | `bg_archive_state_persist` | 1 / 0.00 | 1 / 0.03 | 403 / 154.74 / 8.88 | 428 / 138.13 / 4.47 |
| `state_lock` | `manifest_persist_pitr_lifecycle` | 2 / 1.14 | 0 / 0.00 | 403 / 179.48 / 6.34 | 428 / 183.78 / 5.19 |
| `state_lock` | `manifest_persist_active_boundary` | 1 / 1.27 | 0 / 0.00 | 101 / 68.45 / 4.52 | 105 / 69.09 / 4.88 |

`sync_archive_count` under `pitr_barrier_lock` was `0 / 0.00 ms` across all 6 diagnostic runs.

### Strictly-in-Window Rotation Events (`F_diag`)

| Variant | Strictly in-window | `admission_stopped_clipped_ms` (med / max) | `seal_total_full_ms` (med / max) | `seal_prepare_full_ms` (med / max) | `install_successor_full_ms` (med / max) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `base` | 101 / 101 | 17.49 / 25.56 | 17.49 / 25.56 | 7.97 / 14.42 | 3.88 / 12.77 |
| `cand` | 105 / 105 | 17.38 / 31.55 | 17.38 / 31.55 | 7.97 / 12.57 | 3.85 / 13.76 |

Every single cross-lock cascade above 35 ms disappeared in `cand`. The worst remaining lock event
across all 3 `cand` rounds is a normal `rotate_multi_lane` hold of `32.55 ms` (`seal_rotate_multi_lane`
hold `31.10 ms`).

## 4. Methodology & Cleanup Notes

- **Mid-window sampling normalization**: `worker_cpu_us_per_op`, `tokio_cpu_us_per_op`,
  `inc_seal_cpu_us_per_op`, `agg_bytes_per_op`, and `agg_iops_per_op` divide mid-window `/proc` and
  `/proc/diskstats` rates by full-run `ops_per_sec` and are estimates.
- **Detached execution & verification**: `run_z3_compaction_lock_ab.py` ran detached via `nohup`
  on the VM, writing `runs.partial.csv` after every completed run. All 24/24 runs passed local
  SHA-256 checksum validation (`z3-compaction-lock-ab.tgz: OK`), `summary.json` (`complete: true`,
  `planned_runs: 24`, `completed_runs: 24`), `remote-exit.json` (`failed: false`), and per-run
  `result.json` + `run-metadata.json` checks before any cloud resource was destroyed.
- **Cleanup**: All 5 Terraform-managed resources (VM, boot disk, `/32` SSH firewall, isolated VPC,
  and subnet) were destroyed and confirmed absent (`[]`) across all 6 `gcloud` resource checks.

## 5. Next Steps

With the ~1–3.5 s `compaction_publish` stalls eliminated, the remaining gap between `D_ext`
(`275,987 TPS`, `43.84 µs/op`) and the `#973` parity arm (`350k TPS`) / `#973` baseline
(`399,113 TPS`) points directly to background CPU and I/O overhead:

1. **PR 3 — Same-version incremental-sealing ON/OFF A/B & CPU profile**: Quantify the actual TPS
   cost of the 8 `v8-inc-*` threads (`~5.0–6.3 µs/op` across this matrix) and reduce unnecessary
   scanning/polling overhead.
2. **PR 4 — Full-pipeline sustained acceptance**: Validate sustained multi-rotation throughput and
   tail latency toward the `350k TPS` target (and consider whether `rotate_multi_lane`'s `~17–33 ms`
   remaining pauses or `C_ext`/`D_ext`'s `~174–183 ms` max latency need follow-up) before changing
   any production defaults.
