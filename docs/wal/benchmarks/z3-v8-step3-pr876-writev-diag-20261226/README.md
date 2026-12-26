# Z3 Single-SSD Writev Coalescing Diagnostics & Mixed bytes/op Capture (PR #876)

Same-host 10-run capture on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD) comparing:

- **Arm B (`b4ef08bf`, explicit `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4`)**: Pre-PR-#874 Step 1 + Step 2 baseline (`--no-default-features`, Suite 2 only).
- **Arm C (`6f12fd2b`, default env)**: Merged PR #874 + PR #876 (`#[cfg(feature = "bench")]` zero-behavioral-change `IoWorker` DATA SQE stage diagnostics; `--features bench` for Suite 1, `--no-default-features` for Suite 2).

Every run reports `v8_header_flags = 1` and `v8_native_prep_permits = 4` (`n = 1` per cell). See [PR #875](../z3-v8-step3-pr874-verification-20261226/README.md) for the preceding 22-run PR #874 verification that motivated these diagnostics.

## Executive Summary

### 1. Low `writev` coalescing is directly driven by ready-queue exhaustion (`QueueEmpty`), ruling out contiguity/boundary splitting (Case A)

- Across all 6 `--features bench` workloads, **`QueueEmpty`** accounts for **`96.87%–100.00%`** of all DATA SQEs. **`OffsetGap`** is **`0.000%–0.071%`** (`0–14` SQEs), **`MaxBytes = 0`**, **`Poisoned = 0`**, **`WritevDisabled = 0`**, and **`MaxIovecs`** (`len = 16`) is reached only **`0.00%–0.13%`** on Pure WAL (**`3.06%`** on the PITR final segment).
- **`ready_frames_at_submit`** and **`contiguous_ready_frames`** are virtually identical on every run (`1.13/1.13`, `3.14/3.14`, `3.50/3.50`, `3.45/3.45`, `1.23/1.23`, and `4.80/4.79` on the PITR final segment): frames already in `ready_by_offset` are contiguous, so short `writev` vectors are not caused by offset gaps, group boundaries, or iovec/byte caps — `IoWorker` simply submits immediately whenever frames become ready and drains the queue.
- At submit time on high-concurrency runs (`C512`–`C1024`), **`89.4%–99.4%`** of submits observe **`admitted_not_ready_tickets > 0`** (mean **`4.24–10.16`**, max `50–394`), where `admitted_not_ready_tickets = admitted_ticket_end - placed_ticket_end` covers all admitted tickets not yet placed into `ready_by_offset` (including producer-side encoding/preparation, ingress queueing, predecessor ordering/HoL wait, and worker-side placement — not exclusively Tokio preparation).
- Independently, **`73.1%–83.5%`** of high-concurrency submits occur while **`data_sqe_inflight >= 1`** (mean **`1.53–3.04`** DATA SQEs already in flight on the NVMe device). Because PR #876 records marginal counters rather than a joint-condition counter, the exact fraction of submits satisfying all three defer conditions simultaneously (`len < 4 && data_sqe_inflight > 0 && admitted_not_ready_tickets > 0`) is bounded via Fréchet inequalities (`max(0, pA + pB + pC - 2)` to `min(pA, pB, pC)`):
  - `C512 / T8 / 1 KiB`: **`39.1%–65.5%`**
  - `C512 / T12 / 1 KiB`: **`39.6%–59.9%`**
  - `C1024 / T12 / 1 KiB`: **`40.7%–60.7%`**
  - `C512 / T12 / 256 B`: **`81.9%–83.5%`** (`80.9%` `len = 1`, `99.6%` `len <= 3`, `67,657` SQEs in `2s`)
  - `PITR C512 / T8 / 1 KiB` (final seg): **`16.1%–53.6%`**
  - `C16 / T8 / 1 KiB`: **`32.3%–52.9%`**

### 2. Mixed (`Point` + `Batch64`) vs pure `Batch64` `bytes/op` (`--no-default-features`, `n = 1`)

- **`mixed_t16_b4_1k`** (`12 Point + 4 Batch64` writers, `65,536` ops): PR #874 (`6f12fd2b`) lifts TPS by **`+15.70%`** (`475,911.1 → 550,629.7 TPS`) and cuts P99 latency by **`−15.95%`** (`1.19 → 1.00 ms`), while device-level **`bytes/op`** rises by **`+66.56%`** (`1,493.88 → 2,488.25 B/op`, `+994.37 B/op`; `97,902,592 → 163,069,952` bytes written; device BW `370.36 → 617.13 MiB/s`). This `+994 B/op` overhead is consistent with `Point` proactive lookahead zero-filling upcoming 1 MiB windows subsequently rewritten by `Batch64` threads; however, because this capture is a single short (`n = 1`) run using device-level `/proc/diskstats` writes, an isolated A/B toggling proactive lookahead off in a dedicated PR is needed to confirm attribution cleanly.
- **`batch64_c16_1k`** (pure `Batch64`, `256,000` ops): **`+1.79%`** TPS (`1,196,724.5 → 1,218,127.3 TPS`) with **`−0.07%`** `bytes/op` (`1,158.74 → 1,157.90 B/op`), confirming zero extra zero-fill under pure `Batch64`.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,676 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme_card0`)
- **Source commits** (clean detached checkouts, dirty-checkout check enforced by `run_pr876_z3.py`, zero source patches):
  - Arm B: `b4ef08bf34bf995c0662d0c96f95d982f3fb7edd`
  - Arm C: `6f12fd2baede7ca9a839aca2e1439c24dd8eb4c7`
- **Builds** (see `builds.json`):
  - `b_release` (`--no-default-features`): `sha256=2f478f247935b8bd201a4a36e89e970c63194cd7acded64a7848cfc95dbc43b1` (`53.01s`)
  - `c_release` (`--no-default-features`): `sha256=10ade401e6116ec52741e9942b9fe08a083e241406b571b252f49ec9b218b38f` (`37.62s`)
  - `c_bench` (`--features bench`): `sha256=2854a7673270861909f156eb9e4998489ce6e6092c74bb8ab42bd3a0489e55fc` (`46.03s`)
- **Runner**: `run_pr876_z3.py` (10 planned / 10 completed runs, `rc = 0`; post-capture `summarize_run` was updated to tag `wal_io_counter_scope` and record `wal_io_end` rather than invalid cross-segment diffs when `wal_io_stable == false`, null `bytes_per_op` when `warmup_secs > 0`, and export `cpu_sample_incomplete` / exited-thread counts when threads exit during the CPU sampling window; `runs.csv` was regenerated directly from the verbatim archived per-run `result.json` + `run-metadata.json` outputs)
- **Archived artifacts in this directory**: `builds.json`, `runs.csv`, `summary.json`, `run_pr876_z3.py`, and verbatim `diag_pitr_c512_1k_512m_c_t8_w512.result.json`
- **Verified archive (retained locally off-repo)**: `step3-pr876-z3-results.tar.gz`, `sha256sum = 35d6d3b7bd8961019ae8cbfae34e5bd699f492eda48e3369767c65871f823e3c` (`complete: true`, `failed: false`, `runs_started: 10`, 10/10 `result.json` + `run-metadata.json` verified `rc = 0`)
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: `writev` Coalescing Stage Diagnostics (`--features bench`, Arm C `6f12fd2b`, `n = 1`)

> Diagnostic runs (`--features bench`) are reported strictly for internal attribution, not as unprofiled throughput scores.

> **Segment counter scope (`wal_io_counter_scope` in `runs.csv`)**: The 5 Pure WAL `diag_*` runs stay on a single 1 GiB segment (`wal_io_stable = true`) and report `wal_io_counter_scope = window_delta` (`wal_io_end - wal_io_start`). `diag_pitr_c512_1k_512m_c_t8_w512` triggered 6 `512 MiB` segment rotations (`wal_io_stable = false`, `wal_io_start` inode `28448716` vs `wal_io_end` inode `28448731`), so cross-segment subtraction is invalid; both `runs.csv` (`wal_io_counter_scope = final_segment_snapshot`) and the tables below report the authoritative final-segment `wal_io_end` snapshot verbatim from `diag_pitr_c512_1k_512m_c_t8_w512.result.json` (`12,739` SQEs, `59,941` frames). Suite 2 release runs report `wal_io_counter_scope = not_captured`.

### Stop Reasons, Readiness, Admitted-Not-Placed Backlog, and Inflight DATA SQEs

| Run ID | TPS | DATA SQEs | Mean len | Ready / Contig avg (max) | `QueueEmpty` | `MaxIovecs` | `OffsetGap` | `admitted_not_ready` avg (max, `% > 0`) | `data_sqe_inflight` avg (max, `% >= 1`, `% = 0`) | Joint `len<4 & infl>0 & anr>0` bounds | `wal%` | `bytes/op` | Extent stalls (`wait`, skips) | Solo tickets (`%`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c16_1k_c_t8_w512` | 65,321.8 | 56,898 | 1.13 | 1.13 / 1.13 (6) | 56,898 (100.00%) | 0 (0.00%) | 0 (0.000%) | 1.05 (12, 52.9%) | 1.42 (9, 79.4%, 20.6%) | 32.3%–52.9% | 64.84% | 5,492.50 | 36 (0.55 ms, 7) | 19,926 (15.24%) |
| `diag_c512_1k_c_t8_w512` | 228,661.8 | 51,676 | 3.14 | 3.14 / 3.14 (43) | 51,647 (99.94%) | 21 (0.04%) | 8 (0.015%) | 5.65 (139, 93.4%) | 2.16 (20, 80.2%, 19.8%) | 39.1%–65.5% | 92.20% | 3,237.27 | 220 (5.12 ms, 0) | 4,156 (0.91%) |
| `diag_c512_1k_c_t12_w512` | 241,927.0 | 48,091 | 3.49 | 3.50 / 3.50 (32) | 48,046 (99.91%) | 37 (0.08%) | 8 (0.017%) | 6.46 (50, 99.4%) | 2.24 (28, 80.3%, 19.7%) | 39.6%–59.9% | 95.30% | 3,139.66 | 262 (5.73 ms, 0) | 1,081 (0.22%) |
| `diag_c1024_1k_c_t12_w1024` | 235,369.2 | 47,644 | 3.44 | 3.45 / 3.45 (43) | 47,570 (99.84%) | 60 (0.13%) | 14 (0.029%) | 6.47 (394, 99.3%) | 2.31 (40, 80.7%, 19.3%) | 40.7%–60.7% | 95.29% | 3,149.46 | 284 (6.44 ms, 0) | 1,242 (0.26%) |
| `diag_c512_256b_c_t12_w512` | 260,555.5 | 67,657 | 1.23 | 1.23 / 1.23 (11) | 67,652 (99.99%) | 0 (0.00%) | 5 (0.007%) | 4.24 (85, 98.8%) | 3.04 (55, 83.5%, 16.5%) | 81.9%–83.5% | 94.67% | 1,577.42 | 172 (2.45 ms, 0) | 799 (0.15%) |
| `diag_pitr_c512_1k_512m_c_t8_w512`* | 218,053.2 | 12,739 | 4.71 | 4.80 / 4.79 (43) | 12,340 (96.87%) | 390 (3.06%) | 9 (0.071%) | 10.16 (122, 89.4%) | 1.53 (40, 73.1%, 26.9%) | 16.1%–53.6% | —* | —* | 53 (3.81 ms, 13) | 1,612 (0.94%) |

Across all 6 runs, `worker_submit_reason_max_bytes = 0`, `worker_submit_reason_poisoned = 0`, and `worker_submit_reason_writev_disabled = 0`. `Solo tickets (%)` is computed as `worker_solo_deferred_data_frames / (worker_packed_tickets + worker_solo_deferred_data_frames)`.

\*`diag_pitr_c512_1k_512m_c_t8_w512` overall 10s run stats: `ops = 2,180,755`, `TPS = 218,053.2`, `P50 = 2.11 ms`, `P99 = 5.37 ms`, `P99.9 = 44.31 ms`, `Max = 61.64 ms`, `drain = 2.47 ms`, `Peak RSS = 1,476.61 MiB`, `6/6` rotations `incremental_seal_hit = true` (`5/6` with `0 B` rotation tail, `seg 5 → 6` with `483,328 B` tail), and `6/6` rotations `archive_queue_depth_at_enqueue = 1`. Per-SQE columns show the final-segment `wal_io_end` snapshot (`wal_io_counter_scope = final_segment_snapshot`). `bytes/op` is omitted (`None` in `runs.csv`) for warmup runs because process-wide `/proc/diskstats` writes include the 2s warmup while `ops` counts only the 10s measurement window (future runners should align diskstats sampling with the measurement window). `wal_io_worker_cpu_pct` (`28.19%` in `runs.csv`) is understated due to worker respawns across the 6 rotations; `run_pr876_z3.py` now records `cpu_sample_incomplete` (`exited_thread_count` / `exited_wal_io_worker_count`) whenever any thread present in the start snapshot exits before the end snapshot (archived runs predate per-tid exit tracking, so that column is blank for this capture).

### `writev` Vector Length Distribution (`worker_writev_len_hist`, `1..=16`)

| Run ID | `len = 1` | `len = 2` | `len = 3` | `len = 1..=3` | `len = 4..=8` | `len = 9..=15` | `len = 16` | Total SQEs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c16_1k_c_t8_w512` | 49,910 (87.7%) | 6,340 (11.1%) | 626 (1.1%) | 56,876 (100.0%) | 22 (0.0%) | 0 (0.0%) | 0 (0.00%) | 56,898 |
| `diag_c512_1k_c_t8_w512` | 17,920 (34.7%) | 10,075 (19.5%) | 5,866 (11.4%) | 33,861 (65.5%) | 15,929 (30.8%) | 1,865 (3.6%) | 21 (0.04%) | 51,676 |
| `diag_c512_1k_c_t12_w512` | 10,119 (21.0%) | 11,702 (24.3%) | 7,001 (14.6%) | 28,822 (59.9%) | 17,277 (35.9%) | 1,955 (4.1%) | 37 (0.08%) | 48,091 |
| `diag_c1024_1k_c_t12_w1024` | 10,987 (23.1%) | 11,142 (23.4%) | 6,789 (14.2%) | 28,918 (60.7%) | 16,768 (35.2%) | 1,898 (4.0%) | 60 (0.13%) | 47,644 |
| `diag_c512_256b_c_t12_w512` | 54,758 (80.9%) | 10,833 (16.0%) | 1,797 (2.7%) | 67,388 (99.6%) | 265 (0.4%) | 4 (0.0%) | 0 (0.00%) | 67,657 |
| `diag_pitr_c512_1k_512m_c_t8_w512` (final seg) | 4,487 (35.2%) | 1,432 (11.2%) | 907 (7.1%) | 6,826 (53.6%) | 3,395 (26.7%) | 2,128 (16.7%) | 390 (3.06%) | 12,739 |

## Suite 2: Mixed (`Point` + `Batch64`) & `Batch64` `bytes/op` A/B (`--no-default-features`, `n = 1`)

Both workloads run on a `1 GiB` segment (`2 GiB` target SST, `T8`, `W512`, `1 KiB` values, `wal_batch_size = 64`).

| Run ID | Arm | Workload | TPS (`Δ`) | P50 ms | P99 ms (`Δ`) | Max ms | `cpu/op` µs | `bytes_written` | `bytes/op` (`Δ`) | BW MiB/s | QD | RSS MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mixed_t16_b4_1k_b_t8_w512` | B (`b4ef08bf@P4`) | Mixed (`12 Point + 4 Batch64`, `num=65,536`) | 475,911.1 | 0.46 | 1.19 | 1.24 | 8.03 | 97,902,592 | 1,493.88 | 370.36 | 0.68 | 108.32 |
| `mixed_t16_b4_1k_c_t8_w512` | C (`6f12fd2b`) | Mixed (`12 Point + 4 Batch64`, `num=65,536`) | **550,629.7 (+15.70%)** | 0.38 | **1.00 (−15.95%)** | 1.05 | 8.00 | 163,069,952 | **2,488.25 (+66.56%)** | 617.13 | 0.72 | 107.29 |
| `batch64_c16_1k_b_t8_w512` | B (`b4ef08bf@P4`) | Pure `Batch64` (`16 Batch64`, `num=256,000`) | 1,196,724.5 | 0.83 | 1.49 | 1.70 | 5.10 | 296,636,416 | 1,158.74 | 700.23 | 0.89 | 337.59 |
| `batch64_c16_1k_c_t8_w512` | C (`6f12fd2b`) | Pure `Batch64` (`16 Batch64`, `num=256,000`) | **1,218,127.3 (+1.79%)** | 0.85 | 2.02 (+35.64%) | 2.20 | 5.13 | 296,423,424 | **1,157.90 (−0.07%)** | 699.21 | 0.90 | 337.52 |

In `mixed_t16_b4_1k`, PR #874 increases device-level writes by `+66.56%` (`+994.37 B/op`) alongside `+15.70%` TPS and `−15.95%` P99, consistent with `Point`-only proactive lookahead zero-filling upcoming 1 MiB windows later overwritten by `Batch64` threads (while pure `Batch64` shows `−0.07%` `bytes/op`). Confirming this attribution cleanly requires an isolated toggle-off control run in a separate PR.

## Recommended Next Steps

1. **In-flight-aware bounded `IoWorker` `writev` coalescing (primary PR)**:
   - Defer DATA SQE staging only when **all** of `data_sqe_inflight > 0`, `contiguous_ready_frames < target`, `admitted_not_ready_tickets > 0`, and a fixed non-resetting microsecond deadline has not expired; submit immediately when `data_sqe_inflight == 0` (zero `C = 1` or idle-pipe penalty), on CQE re-evaluation, target met, flush, rotation, or shutdown, while continuing to ingest and place new tickets during the wait.
   - Add a `#[cfg(feature = "bench")]` joint-condition eligibility counter so actual deferrable submits are measured directly rather than bounded from marginals.
   - Sweep configurations on Z3 (`C512 / 256 B` and `C512 / 1 KiB` Pure WAL + PITR): Arm A (current, `0 µs`), Arm B (`target=4, 5 µs`), Arm C (`target=4, 10 µs`), Arm D (`target=8, 10 µs`), Arm E (`target=8, 20 µs`).
2. **Mixed proactive-lookahead write-amp control (separate PR)**: Keep extent-preallocation changes isolated from `writev` coalescing so performance and `bytes/op` attribution stay clean; run an explicit toggle-off A/B on `mixed_t16_b4_1k` before deciding whether to gate `Point` proactive lookahead when `Batch` writers are active.
