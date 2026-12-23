# Z3 Single-SSD A/B Verification: Live V8 Rotation Installed-Seal Reuse (PR #841)

Date: 2026-12-23
Same-host counterbalanced A/B on a single GCP Z3 NVMe Local SSD (`512 MiB` PITR V8 segments, `512 MiB` target SST size, `10s` steady-state measurement window after `2s` warmup, zero source patches, zero `TOYKV_*` env vars).

- **Arm A (baseline)**: `d9252b20d2a5a8979d4822245c1976123cf23658` (pre-#841 `main`, merged PR #840)
- **Arm B (optimized)**: `f7229994fdbedb2f8a22050cf0514e2dcabffa84` (merged PR #841 — reuse verified installed V8 seal with pinned WAL & sidecar FDs during live rotation)

## Executive Summary

Reusing the verified installed V8 seal during live rotation **eliminated the redundant second full-segment scan in `v8_seal_install_successor`**, cutting total per-rotation stop-the-world pause time by **44.6% on `1 KiB`** and **46.3% on `256 B`**:

| Cell (`512 MiB` Segment) | Arm | `seal_prepare_full_ms` | `install_successor_full_ms` | `seal_total_full_ms` | Change (`seal_total`) |
| --- | --- | ---: | ---: | ---: | ---: |
| `C512 / 1 KiB` | A (baseline, n=4) | 2,110.8–2,209.5 | 1,740.6–1,757.0 | 3,870.7–3,977.4 (mean 3,930.6) | — |
| `C512 / 1 KiB` | B (PR #841, n=6) | 2,099.3–2,203.7 | **1.46–1.72** | **2,128.6–2,234.2 (mean 2,176.1)** | **-44.6%** |
| `C512 / 256 B` | A (baseline, n=2) | 2,887.3–2,961.8 | 2,622.7–2,629.2 | 5,561.6–5,629.3 (mean 5,595.4) | — |
| `C512 / 256 B` | B (PR #841, n=4) | 2,894.6–2,984.0 | **1.68–1.84** | **2,966.2–3,054.8 (mean 3,003.9)** | **-46.3%** |

- **`v8_seal_install_successor` speedup**: **`>1,000×` on `1 KiB`** (`~1,749 ms → ~1.60 ms`) and **`>1,400×` on `256 B`** (`~2,626 ms → ~1.74 ms`).
- **Remaining stop-the-world pause**: almost 100% is now **`v8_seal_prepare`** (`~2.15 s` on `1 KiB`, `~2.94 s` on `256 B`), making incremental seal construction the clear next optimization target.
- **Sustained `C512 / 1 KiB` throughput**: formal TPS rose from **`36,281.6`** to **`71,775.3` (+97.8%)** (single repetition per arm; do not treat as a stable long-term throughput delta), and diagnostic TPS rose from **`55,524.0 / 55,111.0`** to **`71,159.3 / 72,231.0` (+29.6% mean)** even while executing **3 rotations instead of 2** inside the 10-second window.
- **Max stall latency**: dropped from **`5.80–5.92 s` → `4.17–4.49 s` (`1 KiB`)** and **`6.55–7.21 s` → `4.28–4.55 s` (`256 B`)**.

## Environment & Methodology

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`), 16 vCPUs (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), ~125.8 GiB RAM.
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4`, `rw,noatime`) mounted at `/mnt/test-ssd` (reconfigured from default 2-disk RAID0 before cloning/building).
- **Toolchain**: repo-pinned `nightly-2026-12-01` (`1.102.0-nightly (75a3786af 2026-11-30)`).
- **Common `write-perf` arguments**:
  `--bench wal_async_point --threads 512 --value-size <V> --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --tokio-threads 8 --pitr-max-segment-bytes 536870912 --target-sst-size 536870912 --timed-steady --warmup-secs 2 --measurement-secs 10 --latency-sample-every 10 --output json`
- **Accounting notes**:
  - Per-segment WAL SQE counter deltas (`worker_data_sqes_submitted`, `worker_fsync_sqe_count`) are omitted (blank) in `runs.csv` whenever `rotation_event_count > 0` because counters reset on segment rotation.
  - `drain_elapsed_ms` includes CPU/counter sampling between `measure_end` and the `JoinSet` drain loop; the 30s drain timeout bounds only the subsequent join.
  - `formal` vs. `diag` runs experience different rotation alignments within the 10-second measurement window, so TPS differences between `formal` and `diag` (or single-run `formal` `256 B`) must not be attributed directly to `bench` instrumentation overhead.

## Full Run Matrix (8 Diagnostic + 4 Formal, Counterbalanced)

| Run ID | Suite | Arm | Value | TPS | Ops (meas) | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | `rot_ev` | `adm_stop` (ms) | `seal_prep` (ms) | `inst_succ` (ms) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_512m_a_r1` | diag | A | 1024 B | 55,524.0 | 555,284 | 2.095 | 3.519 | 4.563 | 5,923.4 | 2.1 | 2 | 5,659.8 | 2,135.7 | 3,504.9 |
| `diag_c512_1k_512m_b_r1` | diag | B | 1024 B | 71,159.3 | 711,635 | 2.087 | 3.810 | 4,212.7 | 4,283.2 | 1,477.2 | 3 | 2,914.0 | 2,881.5 | **3.1** |
| `diag_c512_256b_512m_a_r1` | diag | A | 256 B | 114,037.0 | 1,140,480 | 1.910 | 3.168 | 16.464 | 6,833.5 | 6,787.0 | 1 | 5,561.7 | 2,887.3 | 2,629.2 |
| `diag_c512_256b_512m_b_r1` | diag | B | 256 B | 116,256.8 | 1,162,703 | 1.918 | 3.264 | 4.739 | 4,548.3 | 1,991.6 | 2 | 3,986.6 | 3,914.8 | **1.8** |
| `diag_c512_1k_512m_b_r2` | diag | B | 1024 B | 72,231.0 | 722,421 | 2.133 | 3.538 | 4,095.4 | 4,169.1 | 1,331.9 | 3 | 3,001.8 | 2,970.4 | **3.2** |
| `diag_c512_1k_512m_a_r2` | diag | A | 1024 B | 55,111.0 | 551,122 | 2.124 | 3.587 | 5,915.2 | 5,919.4 | 2.2 | 2 | 5,718.2 | 2,209.5 | 3,489.5 |
| `diag_c512_256b_512m_b_r2` | diag | B | 256 B | 115,369.7 | 1,153,897 | 1.916 | 3.244 | 4.130 | 4,284.3 | 1,766.9 | 2 | 4,277.0 | 4,205.9 | **1.8** |
| `diag_c512_256b_512m_a_r2` | diag | A | 256 B | 113,617.5 | 1,136,287 | 1.881 | 3.275 | 4.392 | 7,212.3 | 7,157.0 | 1 | 5,629.3 | 2,961.8 | 2,622.7 |
| `formal_c512_1k_512m_a_r1` | formal | A | 1024 B | 36,281.6 | 362,874 | 1.898 | 3.256 | 5,794.6 | 5,797.9 | 436.2 | — | — | — | — |
| `formal_c512_1k_512m_b_r1` | formal | B | 1024 B | 71,775.3 | 717,814 | 1.934 | 3.506 | 4,401.3 | 4,492.4 | 3,199.0 | — | — | — | — |
| `formal_c512_256b_512m_b_r1` | formal | B | 256 B | 122,104.5 | 1,221,260 | 1.804 | 3.455 | 4.731 | 4,279.6 | 1,639.8 | — | — | — | — |
| `formal_c512_256b_512m_a_r1` | formal | A | 256 B | 125,541.3 | 1,255,588 | 1.829 | 3.490 | 11.758 | 6,550.4 | 6,481.2 | — | — | — | — |

On `formal_c512_256b_512m`, Arm B's slightly lower 10-second TPS (`122,104.5` vs. `125,541.3`, `-2.7%`) may be related to rotation-window alignment (consistent with `diag`, where Arm B entered 2 rotations while Arm A entered 1, and `max_ms` fell from `6,550.4 ms` to `4,279.6 ms`). Because each formal cell ran only once without rotation phase timestamps, existing data cannot directly prove that causal relationship, and single-run formal TPS deltas should not be treated as stable long-term throughput changes.

## Per-Rotation Event Timelines

Full unclipped per-rotation phase durations (`*_full_ms`) and window-clipped durations (`*_clipped_ms`) are recorded in [`rotation_events.csv`](rotation_events.csv) (16 events total across the 8 diagnostic runs).

- Every Arm A rotation spent `1,740.6–1,757.0 ms` (`1 KiB`) or `2,622.7–2,629.2 ms` (`256 B`) in `install_successor_full_ms`.
- Every Arm B rotation spent `1.46–1.72 ms` (`1 KiB`) or `1.68–1.84 ms` (`256 B`) in `install_successor_full_ms`.
- `seal_wait_state_lock_full_ms` remained `< 0.001 ms` in every rotation across both arms.
- `pitr_archive_total` ran after admission resumed (`3.17–4.69 s` per completed archive inside the window).

## Artifact Verification & GCP Cleanup

- **Local archive**: `rfs1-ab-z3-results.tar.gz` (68 KiB), SHA-256:
  `9431bbfe23fefca13b061c851198174c1e2db6952e7b96768889769152403b05`
- **Completeness check**: `sha256sum -c` passed; `summary.json` reports `complete: true` (`12/12`); `remote-exit.json` reports `failed: false` (`runs_started: 12`); all 12 runs have valid paired `result.json` + `run-metadata.json` with `rc: 0`.
- **GCP teardown**: `terraform destroy` destroyed all 5 resources (VM, lifetime anchor, `/32` SSH firewall rule, subnet, isolated VPC) after local verification passed. All 6 `gcloud` list checks (`instances`, `disks`, `firewall-rules`, `networks`, `subnets`, `routes`) returned `[]`.
