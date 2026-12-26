# Z3 Single-SSD R4 Placement A/B & Worker CPU Attribution Report (PR #888)

Same-host 38-run A/B evaluation on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`) comparing:

- **Arm A (`20eedc59`)**: PR #886 R3 baseline (worker-owned reusable retirement scratch buffers; placement still allocates per-call `planned_units` / `placement_units` / `newly_placed` buffers, uses per-ticket modulo/cursor lookups in the progress ring, and copies packed records through intermediate `SmallVec<8>` buffers).
- **Arm B (`c6bea389`)**: PR #888 R4 (worker-owned reusable `planned_units`, `placement_units`, and `newly_placed_scratch` `Vec` buffers; stack-array borrowing for packed records; single-modulo contiguous `next_slot` wrap-around stepping; batched `TicketProgressRing::update_placed_batch`).

See [PR #887](../z3-v8-step3-pr886-retire-r3-ab-20261226/README.md) for R3, [PR #885](../z3-v8-step3-pr884-retire-r2-ab-20261226/README.md) for R2, [PR #883](../z3-v8-step3-pr882-retire-r1-ab-20261226/README.md) for R1, and [PR #881](../z3-v8-worker-cpu-20261226/README.md) for the initial worker CPU attribution report.

## Executive Summary

1. **R4 measurably lowered placement CPU per ticket, while overall Release TPS stayed flat (`−0.86%` to `+1.02%`)**:
   - On un-sampled diagnostics (`wal_io_end − wal_io_start`), `worker_deferred_placement_cpu_ns / placed_tickets` dropped **`−5.09%`** on `1 KiB` (`715.85 → 679.44 ns/ticket`) and **`−4.33%`** on `256 B` (`618.25 → 591.50 ns/ticket`).
   - In Suite 3 Release `perf` (`wal-io-worker` user-space self weight), `drain_contiguous_packed_nonblocking` fell from **`0.29%` (`3.33%` norm) → `0.19%` (`2.21%` norm)** on `1 KiB` and **`0.32%` (`4.14%` norm) → `0.10%` (`1.24%` norm)** on `256 B`; `try_place_admitted_tickets_batch` fell from **`0.12%` (`1.38%` norm) → `0.05%` (`0.58%` norm)** and **`0.15%` (`1.94%` norm) → `0.08%` (`0.99%` norm)**; `SmallVec` dropped off the `1 KiB` symbol list (`0.02% → not listed`).
   - On `1 KiB C512 T12` diagnostics (`n = 1`), the Arm B run showed `queue_empty` `99.67% → 99.87%`, **`+12.84%` more DATA SQEs** (`39,675 → 44,771`, `frames/SQE` `4.22 → 3.75`), **`+6.26%` more `fdatasync`s** (`10,515 → 11,173`, `tickets/durability_group` `46.34 → 43.45`), and **`+35.09%` more solo frames** (`778 → 1,051`). These single-run observations are consistent with a batching-regression hypothesis (faster local processing draining smaller batches per submit, with extra I/O overhead offsetting the ~36 ns/ticket placement saving), though `n = 1` diagnostics alone do not conclusively prove placement speedup directly caused the SQE increase.
2. **Release A/B summary (3 interleaved pairs per cell)**:
   - `c512_1k_t8`: **`+1.02%`** TPS (`2/3`), P99 `−1.36%` (`2/3`), Worker µs/op `−1.26%` (`2/3`).
   - `c16_1k`: **`+0.34%`** TPS (`2/3`), P99 `−1.83%` (`3/3`), Max `−26.54%` (`3/3`).
   - `pitr_c512_1k_512m_t8`: **`+0.08%`** TPS (`2/3`), P99 `−2.64%` (`3/3`); watch item: `P99.9` (`+2.64%`, `0/3`, `39.10 → 40.13 ms`) and `Max` (`+8.82%`, `0/3`, `49.61 → 53.98 ms`) both regressed and should continue to be monitored in the next round.
   - `c512_256b_t12`: **`−0.27%`** TPS (`1/3`), P99 `+2.13%` (`1/3`), Max `−17.09%` (`3/3`).
   - `c512_1k_t12`: **`−0.86%`** TPS (`1/3`), P99 `+2.55%` (`1/3`), Max `−4.31%` (`2/3`).
3. **Saturation, in-flight load, and SSD headroom (`C512 T12`)**:
   - **Worker CPU saturation**: `wal-io-worker` sampled `cpu_ns / wall_ns` is **`95.37%–95.51%`** (`1 KiB`) and **`95.30%–95.49%`** (`256 B`), idle `(wall - cpu) / loop` is **`1.6–2.3 µs`**, and `poll` is **`0.42%–0.69%`** (`0.29–0.33` empty CQ polls/loop), supporting near single-core CPU saturation.
   - **In-flight load & queue draining**: `inflight_tickets` averages **`90–113`** (max **`427–512`**, zero `worker_group_slot_waits`), while `queue_empty` submits are **`99.67%–100.00%`**, indicating the ready queue is drained immediately rather than continuously backlogged.
   - **SSD headroom**: `dev_avg_qd` of **`0.94–1.02`** in diagnostics (`1.03–1.11` in Release `C512 T12` pure WAL) at **`600–664 MiB/s`** (`1 KiB`) and **`319–368 MiB/s`** (`256 B`) cannot by itself prove SSD headroom under `fdatasync` latency constraints. Overall, current evidence favors a single-core Worker CPU bottleneck, while remaining SSD headroom still requires independent verification.
4. **Next levers on the single worker**:
   - Keep R4 as a clean zero-spill placement cleanup. Note that `TicketProgressRing::update_placed_cell` still acquires and releases `cell.payload` mutex per ticket (deferred from PR #888).
   - The largest remaining single-core slices on Arm B (`1 KiB` / `256 B`) are **`other` (`12.42%` / `15.73%`)**, **`placement` (`13.95%` / `11.55%`)**, **`ring_submit` (`10.37%` / `10.50%`)**, **`retirement` (`10.16%` / `10.72%`)**, **`completion` (`9.04%` / `8.73%`)**, **`durability` (`8.05%` / `10.25%`)**, **`encode` (`7.92%` / `3.18%`)**, and **`wakeup` (`5.45%` / `6.49%`)**. Combined `io_uring` work (`ring_submit` + `durability` + `completion`) is **`~27%–29%`**.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,676 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`; initial bootstrap `/dev/md127` RAID0 was stopped, superblocks zeroed, and `/dev/nvme1n1` reformatted directly before benchmarking). `run_r4_ab_z3.py` rejects `md*`/`dm-*` mount sources and enforces `ext4` + `noatime`.
- **CPU affinity**: `effective_cpus = [0..15]` and `rc = 0` verified on **`38/38`** runs.
- **Source commits** (clean detached checkouts, `source_patch_sha256: null`):
  - Arm A: `20eedc590529dc44f37b9cf3952d651ecae1801f`
  - Arm B: `c6bea389ef878176befeed802ea9af8c51c7a7b7`
- **Builds** (`CARGO_PROFILE_RELEASE_DEBUG=1`, `CARGO_PROFILE_RELEASE_STRIP=none`; see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=2b465301124d7a3574e5a0a5f848d9cefcb14634eb67ad458fa751ff0a35dd18` (`58.03s`)
  - `b_release` (`--no-default-features`): `sha256=83e2f916ac27eae735caea69e58db43f3769977a81e2732153f875accba99569` (`47.99s`)
  - `a_bench` (`--features bench`): `sha256=02c0197f46688466c197cc1ed447b26a1728697fccb08c72a8e606c34bd6371e` (`51.63s`)
  - `b_bench` (`--features bench`): `sha256=bd17c6779fdfd61a59f5f90f9fea83c262767b889997ebc9a3c82034c66a0ffa` (`51.81s`)
- **Runner & archived counters**: `run_r4_ab_z3.py` (38 planned / 38 completed runs, `rc = 0`; `builds.json`, `runs.csv`, and `summary.json` copied verbatim from the verified archive; `runs.csv` cross-checked against `result.json` with `0` mismatches across `38/38` rows; [`diag_counters.json`](diag_counters.json) archives the raw un-sampled `wal_io_end − wal_io_start` deltas, pipeline saturation fields, and 19-stage `worker_cpu` snapshots for all 4 diagnostic runs so Suite 2 tables can be independently recomputed from the repository).
- **Verified archive (retained locally off-repo)**: `step3-r4-ab-z3-results.tar.gz` (`116 KiB`, `sha256sum = 3023d614922d5582d3df9b27578d2849f61458788889852acfce270834244ef5`; `complete: true`, `failed: false`, `runs_started: 38`, `38/38` `result.json` + `run-metadata.json` verified `rc = 0`, `4/4` `perf-worker-self.txt` reports non-empty).
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`) returned empty.

## Suite 1: Release A/B (`--no-default-features`, 30 runs, 3 interleaved pairs)

Pure WAL cells run on a `1 GiB` segment (`2 GiB` target SST, `warmup = 0s`, `measurement = 2s`). `pitr_c512_1k_512m_t8` runs on a `512 MiB` segment (`512 MiB` target SST, `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`, `warmup = 2s`, `measurement = 10s`).

| Cell | TPS Wins (B) | TPS (A → B) | `Δ` TPS | P99 ms (Δ%, wins) | P99.9 ms (Δ%, wins) | Max ms (Δ%, wins) | `cpu/op` µs (Δ%, wins) | Worker CPU% | Worker µs/op | SSD BW (MiB/s) | Avg QD |
| --- | ---: | --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- |
| `c512_1k_t12` | 1/3 | 271,088.7 → 268,745.8 | −0.86% | 4.01 → 4.11 (+2.55%, 1/3) | 5.29 → 5.23 (−1.14%, 2/3) | 7.47 → 7.15 (−4.31%, 2/3) | 41.31 → 41.44 (+0.31%, 1/3) | 91.55 → 91.35% | 3.379 → 3.401 | 663.64 → 661.43 (−0.33%) | 1.0974 → 1.1095 |
| `c512_256b_t12` | 1/3 | 298,756.3 → 297,956.9 | −0.27% | 3.55 → 3.63 (+2.13%, 1/3) | 4.81 → 4.78 (−0.59%, 2/3) | 7.96 → **6.60** (−17.09%, 3/3) | 36.81 → 36.90 (+0.24%, 1/3) | 92.81 → 93.01% | 3.108 → 3.123 | 361.15 → 367.68 (+1.81%) | 1.0345 → 1.0559 |
| `c512_1k_t8` | 2/3 | 239,407.2 → **241,856.8** | +1.02% | 4.53 → **4.47** (−1.36%, 2/3) | 5.67 → 5.61 (−1.08%, 2/3) | 7.12 → 7.63 (+7.10%, 0/3) | 37.00 → **36.78** (−0.61%, 2/3) | 89.30 → 89.08% | 3.731 → **3.683** | 631.12 → 635.69 (+0.72%) | 1.2434 → 1.2555 |
| `c16_1k` | 2/3 | 70,725.4 → **70,969.0** | +0.34% | 0.51 → **0.50** (−1.83%, 3/3) | 0.70 → 0.69 (−1.15%, 1/3) | 1.12 → **0.82** (−26.54%, 3/3) | 43.98 → **43.80** (−0.40%, 2/3) | 60.90 → 60.89% | 8.611 → 8.581 | 347.65 → 348.40 (+0.21%) | 1.2513 → 1.2527 |
| `pitr_c512_1k_512m_t8` | 2/3 | 227,348.4 → 227,523.7 | +0.08% | 5.62 → **5.47** (−2.64%, 3/3) | 39.10 → 40.13 (+2.64%, 0/3) | 49.61 → 53.98 (+8.82%, 0/3) | 41.31 → 41.44 (+0.32%, 1/3) | 32.14 → 32.14%* | 1.414 → 1.413* | 845.57 → 845.43 (−0.02%) | 4.0701 → 4.0951 |

*\*PITR `wal_io_worker_cpu_pct` only covers the final surviving segment worker thread (`cpu_sample_incomplete: true` across segment rotations).*

Per-rep TPS values (from `runs.csv`):
- `c512_1k_t12`: A `[269,345.9, 264,836.4, 279,083.9]`, B `[264,165.9, 276,618.1, 265,453.4]`
- `c512_256b_t12`: A `[306,481.5, 295,206.4, 294,581.0]`, B `[304,702.4, 300,509.5, 288,658.9]`
- `c512_1k_t8`: A `[242,842.6, 239,837.7, 235,541.2]`, B `[238,943.3, 243,490.5, 243,136.7]`
- `c16_1k`: A `[70,961.4, 70,474.1, 70,740.8]`, B `[71,260.4, 70,264.1, 71,382.6]`
- `pitr_c512_1k_512m_t8`: A `[226,947.6, 227,798.0, 227,299.5]`, B `[227,971.0, 227,158.1, 227,442.0]`

## Suite 2: Diagnostics (`--features bench`, 4 runs, `n = 1`)

> Diagnostic runs (`--profile --mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`) are strictly for internal attribution, not unprofiled throughput scores. Raw deltas, saturation fields, and 19-stage `worker_cpu` snapshots are archived in [`diag_counters.json`](diag_counters.json).

### Un-sampled Placement, Encode & Batching Counters (`wal_io_end − wal_io_start`)

| Metric | `diag_c512_1k_t12` (A → B) | `Δ` | `diag_c512_256b_t12` (A → B) | `Δ` |
| --- | ---: | ---: | ---: | ---: |
| Diag TPS | 243,050.5 → 242,180.7 | −0.36% | 259,663.7 → 256,298.1 | −1.30% |
| `worker_deferred_placement_cpu_ns / tkt` | 715.85 → **679.44 ns** | **−5.09%** | 618.25 → **591.50 ns** | **−4.33%** |
| `worker_packed_encode_cpu_ns / frame` | 1,258.12 → 1,235.34 ns | −1.81% | 1,276.88 → 1,267.19 ns | −0.76% |
| `worker_data_sqes_submitted` | 39,675 → 44,771 | **+12.84%** | 64,634 → 66,317 | +2.60% |
| `frames / SQE` | 4.22 → 3.75 | **−11.26%** | 1.24 → 1.22 | −1.70% |
| `worker_fsync_sqe_count` | 10,515 → 11,173 | **+6.26%** | 13,908 → 14,080 | +1.24% |
| `tickets / durability_group` | 46.34 → 43.45 | **−6.22%** | 37.43 → 36.49 | −2.51% |
| `worker_solo_deferred_data_frames` (% of frames) | 778 (0.46%) → 1,051 (0.63%) | **+35.09%** | 749 (0.93%) → 736 (0.91%) | −1.74% |
| `queue_empty` submits | 99.67% → 99.87% | — | 100.00% → 99.99% | — |
| `worker_deferred_allocator_busy_retries` | 580 → 571 | −1.55% | 957 → 871 | −8.99% |
| `worker_deferred_extent_pending_stalls` (wait ms) | 248 (7.26) → 264 (6.36) | — | 162 (2.05) → 155 (2.06) | — |
| `worker_deferred_hol_blocked_polls` (wall ms) | 629 (22.54) → 722 (24.48) | — | 1,042 (27.52) → 968 (24.26) | — |

### Worker Saturation, Idle Wait, Queue Backlog & SSD Headroom

| Metric | `diag_c512_1k_t12` (A → B) | `diag_c512_256b_t12` (A → B) |
| --- | --- | --- |
| Sampled `cpu_ns / wall_ns` (busy%) | `95.37%` → `95.51%` | `95.49%` → `95.30%` |
| Idle `(wall - cpu) / loop` | `2,324.3` → `1,999.2 ns` | `1,589.9` → `1,668.0 ns` |
| `poll` share / `empty_cq_polls / loop` | `0.42%` / `0.29` → `0.44%` / `0.29` | `0.69%` / `0.32` → `0.68%` / `0.33` |
| `inflight_tickets` mean / max | `112.68` / `512` → `105.64` / `492` | `93.00` / `512` → `89.85` / `427` |
| `inflight_groups_max` / `outstanding_write_sqes_max` | `49` / `51` → `95` / `96` | `58` / `59` → `41` / `42` |
| `native_async_credit_wait` (ms / count) | `138.14` / `486,785` → `120.13` / `485,111` | `110.64` / `520,127` → `122.15` / `513,359` |
| `worker_group_slot_waits` | `0` → `0` | `0` → `0` |
| SSD BW (`MiB/s`) / `dev_avg_qd` | `599.56` / `0.9651` → `603.91` / `1.0154` | `319.30` / `0.9421` → `322.61` / `0.9586` |
| Diag `cpu_ns / retired_ticket`* | `4,848.2` → `5,544.7` (+14.4%)* | `5,496.5` → `5,132.0` (−6.6%)* |
| Diag `cpu_ns / placed_ticket`* | `5,676.8` → `5,359.2` (−5.6%)* | `5,684.5` → `6,088.3` (+7.1%)* |

*\*Sampling-skew caveat (`n = 1` diag): in the 1/64 loop sample, `retired_tickets` swung `9,810 → 8,323` on `1 KiB` (`placed_tickets` `8,378 → 8,611`) and `9,403 → 10,269` on `256 B` (`placed_tickets` `9,092 → 8,656`). Use the un-sampled `worker_deferred_placement_cpu_ns / placed_tickets` counter above for placement attribution and the Release `wal_io_worker_cpu_pct / TPS` metric (`n = 3`) for total worker cost (`3.379 → 3.401 µs/op` on `1 KiB`, `3.108 → 3.123 µs/op` on `256 B`).*

### Full 19-Stage Worker CPU Attribution (Arm A → Arm B, R3-matched denominators, sorted by `1 KiB` Arm B share)

| Stage (`denom`) | `1 KiB` A % (`ns/u`) | `1 KiB` B % (`ns/u`) | `Δ(ns/u)` | `256 B` A % (`ns/u`) | `256 B` B % (`ns/u`) | `Δ(ns/u)` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `placement` (`placed_tickets`) | 13.91% (`789.4`) | **13.95%** (`747.7`) | −5.3% | 12.44% (`707.2`) | **11.55%** (`703.1`) | −0.6% |
| `other` (`sampled_loops`) | 11.18% (`5,355.0`) | **12.42%** (`5,281.2`) | −1.4% | 15.80% (`5,313.8`) | **15.73%** (`5,319.8`) | +0.1% |
| `ring_submit` (`data_sqes`) | 9.37% (`6,811.2`) | **10.37%** (`6,658.2`) | −2.2% | 10.70% (`5,450.5`) | **10.50%** (`5,163.1`) | −5.3% |
| `retirement` (`retired_tickets`) | 11.86% (`575.2`) | **10.16%** (`563.2`) | −2.1% | 10.33% (`568.1`) | **10.72%** (`550.3`) | −3.1% |
| `completion` (`cqes`) | 8.59% (`3,168.1`) | **9.04%** (`3,099.2`) | −2.2% | 8.90% (`2,141.6`) | **8.73%** (`2,041.2`) | −4.7% |
| `durability` (`durability_groups`) | 8.47% (`20,252.4`) | **8.05%** (`20,307.2`) | +0.3% | 9.95% (`19,117.7`) | **10.25%** (`19,427.4`) | +1.6% |
| `encode` (`placed_frames`) | 7.56% (`1,250.7`) | **7.92%** (`1,235.8`) | −1.2% | 3.18% (`1,272.5`) | **3.18%** (`1,273.4`) | +0.1% |
| `wakeup` (`wakeups`) | 6.40% (`310.4`) | **5.45%** (`302.0`) | −2.7% | 5.99% (`329.0`) | **6.49%** (`332.9`) | +1.2% |
| `digest` (`retired_tickets`) | 5.95% (`288.6`) | **4.83%** (`267.6`) | −7.3% | 5.62% (`308.7`) | **5.86%** (`300.5`) | −2.7% |
| `sqe_stage` (`data_sqes`) | 2.96% (`2,149.7`) | 3.16% (`2,030.1`) | −5.6% | 2.87% (`1,460.3`) | 2.91% (`1,432.8`) | −1.9% |
| `buffer_recycle` (`buffer_recycles`) | 2.85% (`391.7`) | 3.07% (`401.5`) | +2.5% | 1.73% (`448.5`) | 1.67% (`441.0`) | −1.7% |
| `command_drain` (`incoming_tickets`) | 2.82% (`161.3`) | 2.80% (`151.8`) | −5.9% | 3.18% (`181.9`) | 2.91% (`177.8`) | −2.2% |
| `extent` (`placed_tickets`) | 2.48% (`140.7`) | 2.75% (`147.5`) | +4.9% | 2.26% (`128.6`) | 2.34% (`142.7`) | +10.9% |
| `incoming_reorder` (`incoming_tickets`) | 1.94% (`111.1`) | 2.03% (`110.3`) | −0.7% | 2.20% (`125.8`) | 2.29% (`139.9`) | +11.2% |
| `group_enqueue` (`groups_enqueued`) | 1.21% (`880.9`) | 1.30% (`833.9`) | −5.3% | 1.37% (`695.6`) | 1.40% (`688.1`) | −1.1% |
| `group_build` (`groups_built`) | 1.03% (`746.6`) | 1.17% (`750.6`) | +0.5% | 1.28% (`651.9`) | 1.31% (`644.4`) | −1.1% |
| `cq_reap` (`cqes`) | 0.97% (`357.4`) | 1.07% (`368.3`) | +3.1% | 1.51% (`364.1`) | 1.46% (`341.3`) | −6.3% |
| `poll` (`sampled_loops`) | 0.42% (`201.4`) | 0.44% (`187.2`) | −7.0% | 0.69% (`232.1`) | 0.68% (`228.7`) | −1.4% |
| `stamp` (`placed_frames`) | 0.02% (`3.6`) | 0.01% (`2.1`) | −42.3% | 0.01% (`4.9`) | 0.02% (`6.2`) | +26.5% |

## Suite 3: Release `perf` (`wal-io-worker` user-space self weight, `n = 1`)

User-space `cpu-clock:u` at `397 Hz` with `dwarf,8192` (~`4K` samples per run, `0` lost samples; `displayed_self_sum = 8.71% / 8.61%` on `1 KiB` and `7.73% / 8.09%` on `256 B`; `n = 1` per cell, so treat small shifts as directional).

| Symbol | `1 KiB` A → B raw% (norm%) | `256 B` A → B raw% (norm%) |
| --- | ---: | ---: |
| `drain_contiguous_packed_nonblocking` (2 inst.) | `0.29% (3.33%) → 0.19% (2.21%)` | `0.32% (4.14%) → 0.10% (1.24%)` |
| `try_place_admitted_tickets_batch` | `0.12% (1.38%) → 0.05% (0.58%)` | `0.15% (1.94%) → 0.08% (0.99%)` |
| `update_placed_offset` → `update_placed_cell` (+ `_batch`) | `0.17% (1.95%) → 0.14% (1.63%)` | `0.15% (1.94%) → 0.08%+0.02% (1.24%)` |
| `cfree` | `0.24% (2.76%) → 0.14% (1.63%)` | `0.32% (4.14%) → 0.35% (4.33%)` |
| `flush_durable_batch` | `0.62% (7.12%) → 0.67% (7.78%)` | `0.55% (7.12%) → 0.54% (6.67%)` |
| `try_read_progress_ring_admitted` | `0.31% (3.56%) → 0.33% (3.83%)` | `0.38% (4.92%) → 0.44% (5.44%)` |
| `retire_prefix` | `0.12% (1.38%) → 0.12% (1.39%)` | `0.13% (1.68%) → 0.17% (2.10%)` |
| `SmallVec` | `0.02% (0.23%) → not listed` | `not listed → not listed` |

## Next Steps

1. **Keep R4 as a clean placement cleanup** (reusable scratch buffers, stack-borrowed packed records, single-modulo contiguous ring updates).
2. **Continue single-worker optimization with adjusted priorities** (`1 KiB` Release worker cost is **`3,401 ns/op`**; reaching 350k TPS on one core requires **`≤ 2,857 ns/op`**, a further **`−16.0%`** reduction):
   - **R5 — decompose `other`** (`12.42%` / `15.73%`, constant **`~5,281–5,320 ns/loop`**): clarify remaining unattributed worker-loop CPU before further optimizing.
   - **R6 — `io_uring` submission & batching efficiency** (`ring_submit` + `durability` + `completion` combined **`27.47%`** on `1 KiB` [`10.37%` + `8.05%` + `9.04%`, `27.46%` from rounded shares] and **`29.48%`** on `256 B` [`10.50%` + `10.25%` + `8.73%`]): reduce per-ticket cost while preserving sufficiently large submission batches.
   - **R7 — `wakeup` & per-ticket lock overhead** (`wakeup` `5.45%` / `6.49%`, `302.0` / `332.9 ns/ticket`, plus per-ticket `cell.payload` mutex lock/unlock in `TicketProgressRing::update_placed_cell`).
   - **RFC — single-WAL multi-worker hardware scaling design**: explicitly design around preserving batching efficiency as worker count grows.
3. **Tail-latency watch item**: monitor `pitr_c512_1k_512m_t8` `P99.9` (`+2.64%`, `0/3`) and `Max` (`+8.82%`, `0/3`) in the next round.
