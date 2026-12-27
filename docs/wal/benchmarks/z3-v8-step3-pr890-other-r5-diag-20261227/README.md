# Z3 Single-SSD R5 Worker CPU `other` Stage Diagnostic Report (PR #890)

Focused 18-run same-host diagnostic on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`) evaluating PR #890 (`92a55cd7`) to decompose the previously constant `~5,281–5,320 ns/loop` `other` stage into `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` sampling self-overhead vs `loop_glue` vs `deferred_poll_glue`, and to measure probe perturbation across **Release**, **Bench no-profile**, **Bench `off`**, **Bench `1/256`**, and **Bench `1/64`**.

See [PR #889](../z3-v8-step3-pr888-placement-r4-ab-20261227/README.md) for R4, [PR #887](../z3-v8-step3-pr886-retire-r3-ab-20261226/README.md) for R3, and [PR #881](../z3-v8-worker-cpu-20261226/README.md) for the initial worker CPU attribution report.

## Executive Summary

1. **Current data strongly supports `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` sampling self-overhead as the primary contributor to the prior `~5,300 ns/loop` `other` stage, though true glue cost is not yet fully separated**:
   - Splitting `other` into boundary `other`, `loop_glue`, and `deferred_poll_glue` reduced boundary `other` to **`950.2–1,019.7 ns/loop` (`2.16%–2.74%`)**, closely matching the 4 boundary clock reads (`Sampler::begin`, `enter(loop_glue)`, `drop(loop_glue)`, `Iteration::drop`).
   - Across all 8 sampled runs, one-time back-to-back calibration measured `clock_read_ns_calibrated = 246–293 ns/read` (`247–256 ns/read` at `1/64`), while `sampler_clock_reads` averaged **`29.76–33.23 reads/loop`** (`7,347–9,735 ns/loop` estimated sampler clock cost) plus **`3.18–6.80`** `auxiliary_clock_reads/loop` (`785–1,888 ns/loop`).
   - Because back-to-back calibration is an estimate and part of the sampler clock cost is absorbed inside child stages (`encode`, `placement`, `completion`, `buffer_recycle`, `extent`, `durability`, etc.), `sum3` (`other + loop_glue + deferred_poll_glue` = **`5,664.2–6,045.8 ns/loop`**) being smaller than the total estimated sampler clock cost does not by itself prove 100% of `other` / `loop_glue` / `deferred_poll_glue` is clock reads; true glue cost remains partially unseparated.
2. **Almost all of the `~9%–11%` TPS gap vs Release comes from `--features bench`, not from `worker_cpu` sampling**:
   - `c512_1k_t12`: `rel` `272,504.4` → `bench_noprof` `243,223.0` (**`−10.75%`**) → `diag_off` `242,627.7` (`−10.96%`) → `diag_256` `240,446.6` (`−11.76%`) → `diag_64` `244,199.5` (`−10.39%`).
   - `c512_256b_t12`: `rel` `286,809.3` → `bench_noprof` `261,349.2` (**`−8.88%`**) → `diag_off` `258,087.8` (`−10.01%`) → `diag_256` `259,817.8` (`−9.41%`) → `diag_64` `257,117.8` (`−10.35%`).
   - Relative to `diag_off` (`242,627.7` on `1 KiB`, `258,087.8` on `256 B`), both `diag_256` (`−0.90%` / `+0.67%`) and `diag_64` (`+0.65%` / `−0.38%`) sit within **`±1%`** (note: `diag_256` vs `diag_64` differ by `1.56%` on `1 KiB`), confirming `1/64` loop sampling adds minimal incremental perturbation on top of `--features bench`. Performance acceptance must continue using unprofiled Release builds.
3. **Top remaining Release single-core slices (`diag_64` pooled `r1 + r2`)**:
   - **`io_uring` (`ring_submit + completion + durability`)**: **`26.95%`** on `1 KiB` (`9.84% + 8.64% + 8.47%`) and **`28.49%`** on `256 B` (`10.10% + 8.65% + 9.73%`, `28.48%` from rounded shares).
   - **`placement`**: **`13.66%`** / **`11.99%`**.
   - **`retirement`**: **`10.45%`** / **`10.69%`**.
   - **`encode`**: **`7.58%`** / **`3.30%`**.
   - **`wakeup`**: **`6.16%`** / **`5.91%`**.
   - **`digest`**: **`5.17%`** / **`5.54%`**.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,672 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`; initial bootstrap `/dev/md127` RAID0 was stopped, superblocks zeroed, and `/dev/nvme1n1` reformatted directly before benchmarking). `run_r5_diag_z3.py` rejects `md*`/`dm-*` mount sources and enforces `ext4` + `noatime`.
- **CPU affinity**: `effective_cpus = [0..15]` and `rc = 0` verified on **`18/18`** runs.
- **Source commit** (clean detached checkout, `source_patch_sha256: null`): `92a55cd764600f3a80be80e5fdd0a15b89183368` (PR #890).
- **Builds** (`CARGO_PROFILE_RELEASE_DEBUG=1`, `CARGO_PROFILE_RELEASE_STRIP=none`; see `builds.json`):
  - `release` (`--no-default-features`): `sha256=a0a2d9a43533cdfd186cf927febd754fa85c611acf17321ece585bb92888244f` (`58.48s`)
  - `bench` (`--features bench`): `sha256=c8f823d1880c67ab438967191035ab42594ccd7a0bab37f2bc643b8d870e0d5e` (`51.31s`)
- **Runner & archived counters**: `run_r5_diag_z3.py` (18 planned / 18 completed runs, `rc = 0`; `builds.json`, `runs.csv`, and `summary.json` copied verbatim from the verified archive; [`diag_counters.json`](diag_counters.json) archives raw un-sampled `wal_io_end − wal_io_start` deltas, pipeline saturation fields, and complete 21-stage `worker_cpu` snapshots for all 8 sampled runs so Sections 2 and 3 can be independently recomputed from the repository).
- **Verified archive (retained locally off-repo)**: `step3-r5-diag-z3-results.tar.gz` (`184 KiB`, `sha256sum = 050b856f09c1ca8f3b1ef31254ed11ad2ee748096f21a415bc5573e52396e03b`; `complete: true`, `failed: false`, `runs_started: 18`, `18/18` `result.json` + `run-metadata.json` verified `rc = 0`, `clock_errors == 0` and `sum(stages.*.cpu_ns) == cpu_ns` on all 8 sampled runs).
- **Cloud cleanup verification**: Pre-run firewall audit confirmed only the single `/32` SSH rule on `tcp:22`; `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`) returned empty.

## 1. 5-Level Perturbation Ladder (`runs.csv`)

All 18 runs use `wal_async_point`, `writers = 512`, `tokio_threads = 12`, `inflight_window = 512`, `1 GiB` segment (`2 GiB` target SST), `warmup = 0s`, `measurement = 2s`.

| Cell | Mode | `n` | TPS | vs Release | P99 ms | P99.9 ms | Max ms | Worker % | Worker µs/op | `cpu/op` µs | BW MiB/s | Avg QD |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_t12` | `rel` | 2 | 272,504.4 | 0.00% | 4.03 | 5.37 | 8.71 | 91.55 | 3.359 | 40.84 | 667.38 | 1.2395 |
| `c512_1k_t12` | `bench_noprof` | 1 | 243,223.0 | −10.75% | 4.19 | 5.88 | 8.79 | 94.06 | 3.867 | 45.49 | 607.93 | 1.1751 |
| `c512_1k_t12` | `diag_off` | 2 | 242,627.7 | −10.96% | 4.01 | 5.60 | 8.06 | 94.35 | 3.889 | 45.54 | 605.05 | 1.1626 |
| `c512_1k_t12` | `diag_256` | 2 | 240,446.6 | −11.76% | 4.08 | 5.70 | 7.53 | 94.99 | 3.950 | 45.66 | 601.41 | 1.1748 |
| `c512_1k_t12` | `diag_64` | 2 | 244,199.5 | −10.39% | 4.06 | 5.56 | 9.24 | 94.68 | 3.877 | 45.36 | 605.92 | 1.1511 |
| `c512_256b_t12` | `rel` | 2 | 286,809.3 | 0.00% | 3.80 | 4.78 | 6.84 | 92.80 | 3.236 | 38.01 | 371.01 | 1.1577 |
| `c512_256b_t12` | `bench_noprof` | 1 | 261,349.2 | −8.88% | 4.03 | 5.22 | 7.15 | 94.67 | 3.622 | 41.73 | 333.96 | 1.0760 |
| `c512_256b_t12` | `diag_off` | 2 | 258,087.8 | −10.01% | 4.05 | 5.39 | 7.04 | 94.97 | 3.680 | 41.80 | 328.23 | 1.0413 |
| `c512_256b_t12` | `diag_256` | 2 | 259,817.8 | −9.41% | 3.91 | 5.29 | 7.30 | 94.67 | 3.644 | 41.58 | 321.05 | 1.0074 |
| `c512_256b_t12` | `diag_64` | 2 | 257,117.8 | −10.35% | 4.04 | 5.16 | 6.53 | 95.30 | 3.707 | 41.92 | 320.84 | 1.0126 |

Per-rep TPS values (from `runs.csv`):
- `c512_1k_t12`: `rel` `[271,125.6, 273,883.3]`, `bench_noprof` `[243,223.0]`, `diag_off` `[242,993.1, 242,262.3]`, `diag_256` `[239,877.7, 241,015.5]`, `diag_64` `[241,845.0, 246,553.9]`
- `c512_256b_t12`: `rel` `[284,291.4, 289,327.2]`, `bench_noprof` `[261,349.2]`, `diag_off` `[259,194.1, 256,981.5]`, `diag_256` `[256,470.6, 263,165.0]`, `diag_64` `[255,413.2, 258,822.4]`

## 2. Clock Read Calibration & `other` Decomposition (`diag_counters.json`)

> `diag_256` and `diag_64` runs (`--profile --mutex-lock-sample-every 64`) are strictly for internal attribution, not unprofiled throughput scores. `est_s = sampler_reads/loop × cal_ns` and `est_a = aux_reads/loop × cal_ns` are approximate estimates based on the one-time back-to-back calibration at worker startup.

| Run ID | `loops` | `cal` ns | `sampler` reads/loop | `aux` reads/loop | `est_s` ns/loop | `est_a` ns/loop | `other` ns/loop (%) | `loop_glue` ns/loop (%) | `deferred_poll_glue` ns/loop (%) | `sum3` ns/loop (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_256_c512_1k_t12_r1` | 284 | 293 | 33.23 | 6.44 | 9,735 | 1,888 | 999.8 (2.19%) | 3,109.6 (6.81%) | 1,698.1 (3.72%) | 5,807.6 (12.72%) |
| `diag_256_c512_1k_t12_r2` | 282 | 248 | 31.01 | 5.81 | 7,692 | 1,441 | 963.1 (2.56%) | 3,153.6 (8.38%) | 1,564.5 (4.16%) | 5,681.2 (15.09%) |
| `diag_64_c512_1k_t12_r1` | 1,088 | 256 | 32.88 | 6.73 | 8,417 | 1,723 | 964.0 (2.16%) | 3,061.7 (6.87%) | 1,638.5 (3.68%) | 5,664.2 (12.71%) |
| `diag_64_c512_1k_t12_r2` | 1,053 | 247 | 33.11 | 6.80 | 8,177 | 1,680 | 984.3 (2.23%) | 3,089.2 (7.00%) | 1,664.7 (3.77%) | 5,738.2 (13.00%) |
| `diag_256_c512_256b_t12_r1` | 391 | 265 | 30.29 | 3.19 | 8,028 | 846 | 1,019.7 (2.74%) | 3,166.7 (8.52%) | 1,859.4 (5.00%) | 6,045.8 (16.27%) |
| `diag_256_c512_256b_t12_r2` | 374 | 246 | 29.87 | 3.27 | 7,347 | 804 | 1,006.7 (2.66%) | 3,159.6 (8.35%) | 1,831.7 (4.84%) | 5,998.0 (15.86%) |
| `diag_64_c512_256b_t12_r1` | 1,570 | 254 | 29.76 | 3.25 | 7,560 | 825 | 950.2 (2.72%) | 3,105.4 (8.90%) | 1,798.4 (5.16%) | 5,854.0 (16.79%) |
| `diag_64_c512_256b_t12_r2` | 1,525 | 247 | 29.92 | 3.18 | 7,389 | 785 | 968.3 (2.73%) | 3,148.3 (8.87%) | 1,767.4 (4.98%) | 5,883.9 (16.58%) |

## 3. Full 21-Stage Breakdown (`diag_64` pooled `r1 + r2`, `diag_counters.json`)

| Stage | `1 KiB` % (`ns/loop`, `calls/loop`) | `256 B` % (`ns/loop`, `calls/loop`) |
| --- | ---: | ---: |
| `placement` | 13.66% (`6,058.6`, `0.64`) | 11.99% (`4,216.4`, `0.73`) |
| `retirement` | 10.45% (`4,634.2`, `0.38`) | 10.69% (`3,759.0`, `0.34`) |
| `ring_submit` | 9.84% (`4,364.1`, `0.97`) | 10.10% (`3,552.7`, `0.97`) |
| `completion` | 8.64% (`3,831.8`, `1.00`) | 8.65% (`3,043.3`, `1.00`) |
| `durability` | 8.47% (`3,758.3`, `1.39`) | 9.73% (`3,424.2`, `1.37`) |
| `encode` | 7.58% (`3,360.5`, `2.73`) | 3.30% (`1,159.0`, `0.88`) |
| `loop_glue` | 6.93% (`3,075.2`, `1.00`) | 8.89% (`3,126.5`, `1.00`) |
| `wakeup` | 6.16% (`2,730.8`, `0.38`) | 5.91% (`2,077.2`, `0.34`) |
| `digest` | 5.17% (`2,293.7`, `0.21`) | 5.54% (`1,949.7`, `0.19`) |
| `deferred_poll_glue` | 3.72% (`1,651.4`, `0.99`) | 5.07% (`1,783.1`, `0.99`) |
| `sqe_stage` | 3.12% (`1,383.0`, `1.00`) | 2.87% (`1,009.2`, `1.00`) |
| `buffer_recycle` | 2.80% (`1,243.1`, `3.22`) | 1.65% (`578.9`, `1.33`) |
| `command_drain` | 2.68% (`1,189.9`, `1.00`) | 2.99% (`1,051.5`, `1.00`) |
| `extent` | 2.59% (`1,150.3`, `1.29`) | 2.62% (`920.8`, `1.45`) |
| `other` | 2.20% (`974.0`, `0.00`) | 2.73% (`959.1`, `0.00`) |
| `incoming_reorder` | 2.19% (`973.3`, `0.64`) | 2.50% (`877.9`, `0.73`) |
| `group_enqueue` | 1.21% (`534.9`, `0.62`) | 1.43% (`501.9`, `0.70`) |
| `cq_reap` | 1.12% (`498.6`, `1.00`) | 1.44% (`505.7`, `1.00`) |
| `group_build` | 1.06% (`468.3`, `0.62`) | 1.26% (`444.4`, `0.70`) |
| `poll` | 0.41% (`180.6`, `0.26`) | 0.66% (`230.9`, `0.32`) |
| `stamp` | 0.01% (`5.3`, `0.00`) | 0.01% (`2.7`, `0.00`) |
| **Total** | **100.00%** (`44,360.0`, `2,141` loops) | **100.00%** (`35,174.2`, `3,095` loops) |

## Next Steps

1. **Close R5**: current data strongly supports `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` sampling self-overhead (`~247–256 ns/read` at `1/64` across `~30–33` reads/loop) as the primary contributor to the prior `~5,300 ns/loop` `other` stage, though true glue cost is not yet fully separated from child-stage clock reads.
2. **R6 — `io_uring` submission & batching efficiency** (`ring_submit + completion + durability` = **`26.95%`** on `1 KiB`, **`28.49%`** on `256 B` unrounded): analyze actual CPU cost per `io_uring_enter`, SQEs per submit, CQEs per reap, DATA `writev` batching efficiency, and Durability Group batching efficiency, and focus on preventing premature small-batch splits as worker speed improves.
3. **R7 — `wakeup` & per-ticket lock overhead** (`wakeup` `6.16%` / `5.91%`, plus per-ticket `cell.payload` mutex locking in `TicketProgressRing::update_placed_cell`).
4. **RFC — single-WAL multi-worker hardware scaling design**: explicitly treat hardware scaling and batching efficiency across workers as core acceptance criteria.
