# Z3 Single-SSD R6c-2 Frame Arrival & Scheduling Delay Diagnostic Report (PR #895)

17-run same-host diagnostic on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`, `ext4`, `rw,noatime`) running the merged PR #895 (`97165d9c`) `bench` build (`--features bench`, `--profile`, `--mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`).

This experiment is **strictly diagnostic** (no unprofiled Release performance claims) and answers the four open questions from [R6c-1](../z3-v8-step3-r6c1-coalescing-20261227/README.md) and [R6a](../z3-v8-step3-pr892-r6a-ab-20261227/README.md).

## Executive Summary — Direct Answers to the 4 Diagnostic Questions

1. **At `QueueEmpty`, how many tickets are already prepared/published awaiting placement vs unprepared?**
   - **At `C512`, producer supply is NOT the bottleneck — most missing tickets are already published in `incoming` awaiting placement drain**:
     - `c512_1k_t12` (`Inflight`, `97.3%` of SQEs): mean `unplaced = 5.96` tickets/sample → **`incoming = 4.20` (`70.5%`)**, `buffered = 0.33`, `pending_extent = 0.03`, `unpublished_estimate = 1.43` (`24.0%`). `head_buffered = 30.9%`, `tail_held = 30.9%`, `no_unplaced = 0.9%`.
     - `c512_256b_t12` (`Inflight`, `96.0%` of SQEs): mean `unplaced = 3.77` → **`incoming = 2.52` (`66.8%`)**, `buffered = 0.04`, `pending_extent = 0.00`, `unpublished_estimate = 1.21` (`32.1%`). `head_buffered = 2.3%`, `tail_held = 2.3%`, `no_unplaced = 1.3%`.
   - **At `C16`, producer supply IS the limit**: `c16_1k_t8` (`Inflight`, `75.5%` of SQEs) has `unplaced = 0.97`, **`no_unplaced = 48.5%`** (`51.8%` in `Idle`), `incoming = 0.52`, `unpublished_estimate = 0.40`.
2. **What is the probability that the next physically contiguous DATA frame arrives within `2, 5, 10, 20 µs`?**
   - **Virtually `0%` within `≤ 5 µs` across every cell**, because one monolithic `wal-io-worker` loop takes **`33.8–40.9 µs` (`C512`)** / `21.0 µs` (`C16`).
   - Pooled `Inflight` CDF (**all sampled successors incl. `offset_gap`**; contiguous-only in parentheses):
     - `c512_1k_t12` (`21.5%` gap): `≤ 2 µs` **`0.0%`**, `≤ 5 µs` **`0.0%`** (`0.1%`), `≤ 10 µs` **`11.5%`** (`14.6%`), `≤ 20 µs` **`47.8%`** (`60.9%`), `≤ 50 µs` **`76.0%`** (`96.8%`).
     - `c512_256b_t12` (`16.3%` gap): `≤ 2 µs` **`0.0%`**, `≤ 5 µs` **`0.0%`**, `≤ 10 µs` **`26.9%`** (`32.2%`), `≤ 20 µs` **`70.3%`** (`84.0%`), `≤ 50 µs` **`82.2%`** (`98.2%`).
     - `c16_1k_t8` (`25.7%` gap): `≤ 5 µs` **`0.4%`** (`0.5%`), `≤ 10 µs` **`19.8%`** (`26.6%`), `≤ 20 µs` **`46.3%`** (`62.4%`), `≤ 50 µs` **`71.7%`** (`96.5%`).
3. **Does durability `Inflight` offer a better natural batching opportunity?**
   - **`Ready` had `0` SQEs across all 9 baseline runs** — durability requests never waited behind DATA staging.
   - **`Inflight` dominates (`97.3%` on `1 KiB`, `96.0%` on `256 B`, `75.5%` on `C16`) and has far fewer offset discontinuities (`offset_gap`) than `Idle`**:
     - `1 KiB`: `Idle` **`53.6%` gap** vs `Inflight` **`21.5%` gap**.
     - `256 B`: `Idle` **`49.0%` gap** vs `Inflight` **`16.3%` gap**.
     - `C16`: `Idle` **`58.6%` gap** vs `Inflight` **`25.7%` gap**.
   - Without waiting, actual `frames/SQE` was nearly identical in both states (`3.108` vs `3.109` on `1 KiB`, `1.175` vs `1.156` on `256 B`), showing the worker drains immediately without exploiting `Inflight`'s lower gap rate.
4. **Why does a configured `2 µs` wait average `~18 µs` (`~16 µs` overshoot)?**
   - **Because the monolithic `wal-io-worker` loop takes `32.1–40.3 µs` per iteration (`94–96%` CPU, only `1.4–2.0 µs` idle)**.
   - Overshoot is nearly independent of the configured deadline (`2 µs` vs `5 µs`):
     - `c512_1k_t12`: `b_4_2` (`2 µs`) `mean_wait = 18.06 µs`, **`overshoot_mean = 16.06 µs`**; `c_4_5` (`5 µs`) `mean_wait = 19.40 µs`, **`overshoot_mean = 14.94 µs`**.
     - `c512_256b_t12`: `b_4_2` (`2 µs`) `mean_wait = 13.93 µs`, **`overshoot_mean = 11.52 µs`**; `c_4_5` (`5 µs`) `mean_wait = 16.44 µs`, **`overshoot_mean = 11.27 µs`**.
   - `deadline_overshoot_hist` on `c512_1k_t12 b_4_2` is bimodal: `9.6% ≤ 1 µs`, `3.8% 1–2 µs`, `35.4% 2–5 µs`, `16.9% 5–10 µs`, `8.2% 10–20 µs`, **`16.7% 20–50 µs`**, **`9.0% 50–100 µs`**, `0.5% 100–1000 µs` (exact match: `overshoot_count == deadline_expired == 35,020`). The `20–100 µs` tail matches the full `~39–40 µs` worker loop (`placement 5.07 µs`, `retirement 4.15 µs`, `durability 3.64 µs`, `ring_submit 3.35 µs`, `loop_glue 2.98 µs`, `completion 2.73 µs`, `encode 2.69 µs`, `wakeup 2.45 µs`, `digest 1.94 µs`, `deferred_poll_glue 1.78 µs`).

### Strategic Decision for R6c

- **Do NOT tune short `2–5 µs` timer waits further** — they cannot fire on time inside a `32–40 µs` single-threaded loop, and virtually zero contiguous frames arrive inside `5 µs`.
- **At `C512`, optimize worker scheduling and per-loop CPU — NOT producer supply**:
  1. **Drain `incoming` before deciding `QueueEmpty` / defer / submit** (zero extra sleep needed to capture the `4.20` tickets on `1 KiB` / `2.52` on `256 B` already sitting in `incoming`, and avoid splitting `DATA` across loops while `tail_held = 30.9%` on `1 KiB`).
  2. **Continue cutting `wal-io-worker` CPU per loop** (`R6a-2` enqueue/completion scans → `R6b` `IOSQE_IO_LINK` + `setup_defer_taskrun()` → `R7` `wakeup` + progress-ring mutexes), because shrinking the `32–40 µs` loop directly lowers both `ns/op` and scheduling overshoot.
  3. Revisit timer-based batching only if loop duration drops well below the target wait or if `incoming` is drained eagerly first.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,680 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`; initial bootstrap `/dev/md127` RAID0 was stopped, superblocks zeroed, and `/dev/nvme1n1` reformatted directly before benchmarking). `run_r6c2_z3.py` rejects `md*`/`dm-*` mount sources and enforces `ext4` + `noatime`.
- **Source commit** (clean detached checkout, `source_patch_sha256: null`): `97165d9c052a24ad68c63444ff767f97b8196f5f` (PR #895)
- **Build** (`CARGO_PROFILE_RELEASE_DEBUG=1`, `CARGO_PROFILE_RELEASE_STRIP=none`; see [`builds.json`](builds.json)):
  - `bench` (`--features bench`): `sha256=becc88d0ec99d9ae626d736cef695b1a022e877f4b8912b807631c666b2d05ce` (`61.61s`)
- **Configuration**: `wal_async_point`, parallel worker, `1 GiB` segment (`2 GiB` target SST), `warmup = 0s`, `measurement = 2s`, `--latency-sample-every 10`, `--profile --mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`. All `17/17` runs verified `v8_header_flags == 1` (deferred placement + page packing active), `wal_io_stable == true`, `effective_cpus == [0..15]`, `clock_errors == 0`, exact 21-stage sum, and non-zero `worker_arrival` counts.
- **Verified archive (retained locally off-repo)**: `step3-r6c2-diag-z3-results.tar.gz` (`254 KiB`, `sha256sum = 1aaf16ed8c74e9ac4d18bbf82a8cfc11c9958d75aa3781407933a0db7bf27ead`; `complete: true`, `failed: false`, `runs_started: 17`, `0` CSV mismatches).
- **Pre-run firewall & cloud cleanup verification**: Pre-run audit confirmed zero global/regional network firewall policies and only the single `/32` SSH rule on `tcp:22`; `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud compute` checks (`instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`) returned empty.

## Suite 1: Baseline Frame Arrival & Backlog (`coalesce = 0/0`, 9 runs, pooled 3 reps/cell)

`tickets/sync` uses `(worker_packed_tickets + worker_solo_deferred_data_frames) / worker_fsync_sqe_count` (exact for these single-frame `wal_async_point` writes). `Ready` recorded `0` SQEs in all 9 runs and is omitted from the table.

| Cell | Mean TPS | `f/SQE` | `DATA / 1k` | `fsync / 1k` | `t / sync` | `wall / loop` (`cpu`, `idle`) |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `c512_1k_t12` | 240,126.1 | 3.109 | 112.29 | 26.90 | 37.25 | `40.86 µs` (`38.94`, `1.92`) |
| `c512_256b_t12` | 253,596.5 | 1.157 | 151.79 | 27.33 | 36.66 | `33.78 µs` (`32.26`, `1.52`) |
| `c16_1k_t8` | 62,903.4 | 1.134 | 434.95 | 146.37 | 6.83 | `21.01 µs` (`17.07`, `3.94`) |

### Per-State Arrival Breakdown & Backlog Means per Empty Sample

| Cell | State | SQEs (%) | `f/SQE` | `qe %` | `es` | `offset_gap` (%) | `unplaced` | `incoming` | `buffered` | `unpub_est` | `pend_ext` | `head_buf` | `tail_held` | `no_unpl` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_t12` | `Idle` | 4,369 (2.7%) | 3.108 | 99.9% | 67 | 37 (53.6%) | 7.25 | 5.54 | 0.34 | 1.37 | 0.00 | 32.8% | 32.8% | 1.5% |
| `c512_1k_t12` | `Inflight` | 157,474 (97.3%) | 3.109 | 99.9% | 2,461 | 529 (21.5%) | 5.96 | **4.20** | 0.33 | 1.43 | 0.03 | **30.9%** | **30.9%** | 0.9% |
| `c512_256b_t12` | `Idle` | 9,295 (4.0%) | 1.175 | 100.0% | 144 | 71 (49.0%) | 3.51 | 2.41 | 0.08 | 1.03 | 0.00 | 4.9% | 4.9% | 3.5% |
| `c512_256b_t12` | `Inflight` | 221,770 (96.0%) | 1.156 | 100.0% | 3,466 | 566 (16.3%) | 3.77 | **2.52** | 0.04 | 1.21 | 0.00 | 2.3% | 2.3% | 1.3% |
| `c16_1k_t8` | `Idle` | 40,275 (24.5%) | 1.231 | 100.0% | 631 | 370 (58.6%) | 1.10 | 0.55 | 0.08 | 0.48 | 0.00 | 7.6% | 7.6% | **51.8%** |
| `c16_1k_t8` | `Inflight` | 123,976 (75.5%) | 1.102 | 100.0% | 1,938 | 498 (25.7%) | 0.97 | 0.52 | 0.04 | 0.40 | 0.00 | 4.4% | 4.4% | **48.5%** |

### Contiguous Successor Arrival CDF (all sampled successors incl. `offset_gap`; contiguous-only in parentheses)

| Cell | State | `≤ 1 µs` | `≤ 2 µs` | `≤ 5 µs` | `≤ 10 µs` | `≤ 20 µs` | `≤ 50 µs` | `≤ 100 µs` | `≤ 1000 µs` | `gap` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_t12` | `Idle` | 0.0% (0.0%) | 0.0% (0.0%) | 0.0% (0.0%) | 4.3% (9.4%) | 21.7% (46.9%) | 40.6% (87.5%) | 42.0% (90.6%) | 46.4% (100.0%) | 53.6% |
| `c512_1k_t12` | `Inflight` | 0.0% (0.0%) | 0.0% (0.0%) | 0.0% (0.1%) | **11.5%** (14.6%) | **47.8%** (60.9%) | 76.0% (96.8%) | 78.2% (99.6%) | 78.5% (100.0%) | 21.5% |
| `c512_256b_t12` | `Idle` | 0.0% (0.0%) | 0.0% (0.0%) | 0.0% (0.0%) | 5.5% (10.8%) | 43.4% (85.1%) | 50.3% (98.6%) | 50.3% (98.6%) | 51.0% (100.0%) | 49.0% |
| `c512_256b_t12` | `Inflight` | 0.0% (0.0%) | 0.0% (0.0%) | 0.0% (0.0%) | **26.9%** (32.2%) | **70.3%** (84.0%) | 82.2% (98.2%) | 83.4% (99.7%) | 83.7% (100.0%) | 16.3% |
| `c16_1k_t8` | `Idle` | 0.0% (0.0%) | 0.0% (0.0%) | 0.0% (0.0%) | 11.7% (28.4%) | 27.9% (67.4%) | 41.0% (99.2%) | 41.4% (100.0%) | 41.4% (100.0%) | 58.6% |
| `c16_1k_t8` | `Inflight` | 0.0% (0.0%) | 0.0% (0.0%) | 0.4% (0.5%) | **19.8%** (26.6%) | **46.3%** (62.4%) | 71.7% (96.5%) | 73.9% (99.5%) | 74.3% (100.0%) | 25.7% |

*(Raw counts note: on `c512_1k_t12 Idle`, `es = 67` while `sum(contiguous_ns_hist) + offset_gap = 69` because a sample armed near the start boundary or drained across the measurement window boundary can complete inside the window.)*

## Suite 2: Coalescing Deadline Overshoot & Loop Anatomy (8 runs, pooled 2 reps/arm)

| Cell / Arm | `target / wait` | Mean TPS | `defers` | Mean Wait | Target % | Expired % | Inflight0 % | NoAdmit % | `overshoot` count (`mean`) | `wall / loop` (`cpu`, `idle`) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `c512_1k_t12 b_4_2` | `4 / 2 µs` | 241,407.1 | 46,450 | 18.06 µs | 17.79% | 75.39% | 6.21% | 0.61% | 35,020 (**16.06 µs**) | 40.29 µs (38.30, 1.99) |
| `c512_1k_t12 c_4_5` | `4 / 5 µs` | 238,375.0 | 44,753 | 19.40 µs | 20.64% | 71.64% | 7.07% | 0.66% | 32,059 (**14.94 µs**) | 39.40 µs (37.51, 1.88) |
| `c512_256b_t12 b_4_2` | `4 / 2 µs` | 252,517.0 | 97,176 | 13.93 µs | 0.60% | 90.17% | 8.21% | 1.02% | 87,625 (**11.52 µs**) | 32.09 µs (30.68, 1.41) |
| `c512_256b_t12 c_4_5` | `4 / 5 µs` | 250,446.8 | 87,989 | 16.44 µs | 0.87% | 88.53% | 9.29% | 1.32% | 77,894 (**11.27 µs**) | 32.79 µs (31.35, 1.44) |

### `deadline_overshoot_hist` Distribution

| Cell / Arm | `≤ 1 µs` | `1–2 µs` | `2–5 µs` | `5–10 µs` | `10–20 µs` | `20–50 µs` | `50–100 µs` | `100–1000 µs` | `> 1 ms` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c512_1k_t12 b_4_2` | 9.6% | 3.8% | 35.4% | 16.9% | 8.2% | **16.7%** | **9.0%** | 0.5% | 0.0% |
| `c512_1k_t12 c_4_5` | 18.7% | 15.9% | 19.9% | 10.1% | 9.1% | **17.4%** | **8.2%** | 0.5% | 0.0% |
| `c512_256b_t12 b_4_2` | 10.9% | 4.9% | 41.2% | 19.4% | 8.5% | 9.0% | 5.5% | 0.5% | 0.0% |
| `c512_256b_t12 c_4_5` | 20.1% | 16.9% | 23.4% | 13.2% | 9.4% | 11.1% | 5.4% | 0.5% | 0.0% |

### Top Loop-Stage Contributors (`c512_1k_t12 b_4_2` / `c512_256b_t12 b_4_2`)

| Stage | `1 KiB b_4_2` (`µs/loop`, %) | `256 B b_4_2` (`µs/loop`, %) |
| --- | ---: | ---: |
| `placement` | 5.07 µs (13.2%) | 3.54 µs (11.5%) |
| `retirement` | 4.15 µs (10.8%) | 3.37 µs (11.0%) |
| `durability` | 3.64 µs (9.5%) | 3.27 µs (10.6%) |
| `ring_submit` | 3.35 µs (8.8%) | 2.46 µs (8.0%) |
| `loop_glue` | 2.98 µs (7.8%) | 2.97 µs (9.7%) |
| `completion` | 2.73 µs (7.1%) | 2.20 µs (7.2%) |
| `encode` | 2.69 µs (7.0%) | 1.03 µs (3.4%) |
| `wakeup` | 2.45 µs (6.4%) | 1.99 µs (6.5%) |
| `digest` | 1.94 µs (5.1%) | 1.69 µs (5.5%) |
| `deferred_poll_glue` | 1.78 µs (4.6%) | 1.79 µs (5.8%) |

Complete per-run `wal_io_deltas`, `worker_arrival`, `pipeline_saturation`, and 21-stage `worker_cpu` snapshots are archived in [`diag_counters.json`](diag_counters.json), alongside verbatim [`runs.csv`](runs.csv), [`builds.json`](builds.json), [`plan.json`](plan.json), [`host-metadata.json`](host-metadata.json), [`summary.json`](summary.json), [`remote-exit.json`](remote-exit.json), and [`run_r6c2_z3.py`](run_r6c2_z3.py).
