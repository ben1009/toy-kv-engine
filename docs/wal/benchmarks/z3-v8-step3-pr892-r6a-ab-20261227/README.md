# Z3 Single-SSD R6a Completion Path A/B Report (PR #892)

Same-host 38-run A/B evaluation on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`) evaluating PR #892 (R6a) in isolation before pursuing R6a-2 or R6b:

- **Arm A (`f85eda40`)**: `main` immediately before PR #892 (R5 baseline; `std::collections::HashMap` with SipHash-1-3 on 5 worker-private maps and temporary `Vec` allocations per completion/cancellation batch).
- **Arm B (`639ee459`)**: PR #892 R6a (`ahash::AHashMap` on `WorkerCore::{groups, writes, ready_by_offset, coalesced_sqes}`, `WorkerCore::close::cancelled_by_group`, and `group_permits`; reusable `events_scratch` and `completed_groups_scratch` `Vec`s; single-pass `group_order.retain`).

See [PR #891](../z3-v8-step3-pr890-other-r5-diag-20261227/README.md) for R5, [PR #889](../z3-v8-step3-pr888-placement-r4-ab-20261227/README.md) for R4, and [PR #887](../z3-v8-step3-pr886-retire-r3-ab-20261226/README.md) for R3.

## Executive Summary

1. **R6a delivered standalone Release TPS gains at `C512 T12` and eliminated SipHash-1-3 from Release `perf`**, making it the cleanest worker-side win since R2:
   - `c512_1k_t12`: **`268,423.7 → 272,102.3 TPS` (`+1.37%`, `2/3`)**, `worker_cpu_ns_per_op` **`3,395.33 → 3,319.19 ns/op` (`−2.24%`, `2/3`)**, `P99` **`4.028 → 4.002 ms` (`−0.65%`, `2/3`)**, `Max` **`7.381 → 6.463 ms` (`−12.44%`, `3/3`)**, `cpu/op` **`41.494 → 41.087 µs` (`−0.98%`, `2/3`)**.
   - `c512_256b_t12`: **`295,436.1 → 299,468.5 TPS` (`+1.36%`, `3/3`)**, `worker_cpu_ns_per_op` **`3,135.58 → 3,099.17 ns/op` (`−1.16%`, `2/3`)**, `P99` **`3.583 → 3.570 ms` (`−0.36%`, `2/3`)**, `cpu/op` **`37.233 → 36.883 µs` (`−0.94%`, `3/3`)** (note: `Max` rose `6.505 → 7.693 ms`, `+18.26%`, driven by one rep outlier `10.330 ms`).
   - `c16_1k`: **`70,314.1 → 70,599.2 TPS` (`+0.41%`, `2/3`)**, `worker_cpu_ns_per_op` **`8,631.34 → 8,360.19 ns/op` (`−3.14%`, `3/3`)**, `Max` **`1.130 → 0.942 ms` (`−16.62%`, `2/3`)**.
   - `c512_1k_t8`: **`242,035.2 → 240,556.8 TPS` (`−0.61%`, `1/3`)**, `worker_cpu_ns_per_op` flat (`3,680.15 → 3,677.35 ns/op`, `−0.08%`, `2/3`).
   - `pitr_c512_1k_512m_t8` (watch item): **`226,016.6 → 226,123.3 TPS` (`+0.05%`, `1/3`)**, `P99.9` **`39.126 → 39.133 ms` (`+0.02%`, `1/3`)**, `Max` **`52.885 → 54.763 ms` (`+3.55%`, `1/3`)**.
2. **Completion and map-heavy stages dropped sharply in Suite 2 diagnostics (`n = 1`)** *(R6a evaluated `AHashMap`, scratch reuse, and single-pass `retain` together; individual contributions were not isolated)*:
   - **`completion_ns_per_cqe`**: **`2,992.74 → 2,097.01 ns/CQE` (`−29.9%`)** on `1 KiB`, **`2,065.91 → 1,575.35 ns/CQE` (`−23.7%`)** on `256 B`. Normalized by sampled `retired_tickets` (`n = 1`, subject to sampling skew), `completion` fell **`430.08 → 419.62 ns/retired_ticket` (`−2.4%`)** on `1 KiB` and **`433.21 → 355.81 ns/retired_ticket` (`−17.9%`)** on `256 B`.
   - **`sqe_stage` (`data_sqes`)**: **`2,082.5 → 1,300.5 ns` (`−37.5%`)** on `1 KiB`, **`1,418.6 → 1,097.3 ns` (`−22.7%`)** on `256 B`.
   - **`group_enqueue` (`groups_enqueued`)**: **`819.1 → 649.3 ns` (`−20.7%`)** on `1 KiB`, **`740.0 → 587.6 ns` (`−20.6%`)** on `256 B`.
   - **`ring_submit` (`data_sqes`)**: **`6,580.6 → 5,934.2 ns` (`−9.8%`)** on `1 KiB`, **`5,275.0 → 4,947.3 ns` (`−6.2%`)** on `256 B`.
   - **`durability` (`durability_groups`)**: **`19,979.4 → 18,858.6 ns` (`−5.6%`)** on `1 KiB`, **`19,061.4 → 18,388.9 ns` (`−3.5%`)** on `256 B`.
   - Consistent with earlier faster-worker runs (#872, #889), the single-run diagnostics also showed smaller batches per submit/sync: `DATA SQEs / 1,000 ops` **`95.06 → 122.26` (`+28.6%`)** on `1 KiB` and **`128.07 → 144.70` (`+13.0%`)** on `256 B`, `frames/SQE` **`3.6463 → 2.8667`** (`1 KiB`) / **`1.2294 → 1.1746`** (`256 B`), `tickets/group` (solo-inclusive single-frame point writes: `(packed_tickets + solo_frames) / fsync`) **`42.32 → 37.85` (`−10.6%`)** / **`37.23 → 35.24` (`−5.3%`)**, and `fdatasync` **`11,246 → 12,371`** / **`13,805 → 14,615`**. These `n = 1` diagnostics are compatible with the hypothesis that faster completion drains smaller batches and partially offsets CPU savings (explaining why `−29.9%` per-CQE became `+1.37%` Release TPS), which elevates **R6c** batching co-design to the top priority.
3. **Release `perf` confirms SipHash-1-3 is completely eliminated**:
   - `<std::hash::random::RandomState as BuildHasher>::hash_one::<&RequestId>` and `<Hasher<Sip13Rounds> as Hasher>::write` dropped from **`0.61%` self (`6.80%` norm user)** on `1 KiB` and **`0.24%` self (`2.96%` norm user)** on `256 B` to **absent (`0.00%`)** in Arm B.
   - Total HashMap/SipHash/AHash self weight (excluding `crc32fast::Hasher`) fell **`0.92% → 0.21%` (`10.27% → 2.70%` norm user, `−73.7%`)** on `1 KiB` and **`0.40% → 0.16%` (`4.93% → 2.16%` norm user, `−56.2%`)** on `256 B`.
   - Allocator (`libc` + `__rustc::__rdl_`/`__rust_`) self weight stayed in the `0.29%–0.37%` range (`3.24% → 4.37%` norm user on `1 KiB`; `4.07% → 4.99%` on `256 B`), dominated by `cfree` (`0.23%–0.28%` self).
4. **Recommendation**: Keep R6a merged. Given three rounds of observed batching shrinkage alongside worker speedups (#872, #889, #893), reprioritize the roadmap to **R6c → R6a-2 → R6b → R7 → RFC**: decouple worker CPU speed from I/O submission/batching first (R6c), then eliminate full scans in both Completion (`group_order.retain`) and Enqueue (`self.groups.values().any()`) (R6a-2), followed by independent `IOSQE_IO_LINK` / `setup_defer_taskrun()` evaluation (R6b), `wakeup`/per-ticket lock (R7), and single-WAL multi-worker scaling (RFC). No R6a-2 or R6b code changes are included in this PR.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,664 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`; initial bootstrap `/dev/md127` RAID0 was stopped, superblocks zeroed, and `/dev/nvme1n1` reformatted directly before benchmarking). `run_r6a_ab_z3.py` rejects `md*`/`dm-*` mount sources and enforces `ext4` + `noatime`.
- **CPU affinity**: `effective_cpus = [0..15]` and `rc = 0` verified on **`38/38`** runs.
- **Source commits** (clean detached checkouts, `source_patch_sha256: null`):
  - Arm A: `f85eda40c8111079fd382ac103f457526538e7e2`
  - Arm B: `639ee45966b61f74ba077e8aac085b3136eaf896`
- **Builds** (`CARGO_PROFILE_RELEASE_DEBUG=1`, `CARGO_PROFILE_RELEASE_STRIP=none`; see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=f53803d7a3b1e01f6c32e7b9861f670fef9a611ca8ee17d42b31c9e1515585d3` (`58.34s`)
  - `b_release` (`--no-default-features`): `sha256=730f88536624508240fd8563eb2ea1865f0c1279b3687799ac998a7b348d1593` (`47.46s`)
  - `a_bench` (`--features bench`): `sha256=a7cd5fc04431b82e455b7ed6bb314da168b9020cb17217a1aff2de3c93cd2e49` (`51.53s`)
  - `b_bench` (`--features bench`): `sha256=c759b00dd5cc64eb2e0ce4595d6975489309f802e20a0d960e928d8e03b4fcfe` (`51.44s`)
- **Runner & archived counters**: `run_r6a_ab_z3.py` (38 planned / 38 completed runs, `rc = 0`; `builds.json`, `runs.csv`, and `summary.json` copied verbatim from the verified archive; `runs.csv` cross-checked against `result.json` with `0` mismatches across `38/38` rows; [`diag_counters.json`](diag_counters.json) archives raw un-sampled `wal_io_end − wal_io_start` deltas, pipeline saturation fields, and complete 21-stage `worker_cpu` snapshots for all 4 diagnostic runs).
- **Verified archive (retained locally off-repo)**: `step3-r6a-ab-z3-results.tar.gz` (`114 KiB`, `sha256sum = dddcce9c40cb08a9b39239be3f9ed76e19db7575e55d23d1a42e0c3d587d16bd`; `complete: true`, `failed: false`, `runs_started: 38`, `38/38` `result.json` + `run-metadata.json` verified `rc = 0`, `clock_errors == 0` and `sum(stages.*.cpu_ns) == cpu_ns` on all 4 diagnostic runs, `4/4` `perf-worker-self.txt` and `perf-worker-children.txt` non-empty).
- **Pre-run firewall & cloud cleanup verification**: Pre-run audit confirmed zero global/regional network firewall policies and only the single `/32` SSH rule on `tcp:22`; `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud compute` checks (`instances`, `disks`, `firewall-rules`, `networks`, `networks subnets`) returned empty.

## Suite 1: Release A/B (`--no-default-features`, 30 runs, 3 interleaved pairs)

Pure WAL cells run on a `1 GiB` segment (`2 GiB` target SST, `warmup = 0s`, `measurement = 2s`). `pitr_c512_1k_512m_t8` runs on a `512 MiB` segment (`512 MiB` target SST, `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`, `warmup = 2s`, `measurement = 10s`).

| Cell | TPS Wins (B) | TPS (A → B) | `Δ` TPS | P99 ms (Δ%, wins) | P99.9 ms (Δ%, wins) | Max ms (Δ%, wins) | `cpu/op` µs (Δ%, wins) | Worker CPU% | Worker `ns/op` (Δ%, wins) | SSD BW (MiB/s) | Avg QD |
| --- | ---: | --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- |
| `c512_1k_t12` | 2/3 | 268,423.7 → **272,102.3** | **+1.37%** | 4.028 → **4.002** (−0.65%, 2/3) | 5.277 → **5.178** (−1.88%, 2/3) | 7.381 → **6.463** (−12.44%, 3/3) | 41.494 → **41.087** (−0.98%, 2/3) | 91.13 → 90.30% | 3,395.33 → **3,319.19** (−2.24%, 2/3) | 658.06 → 671.22 (+2.00%) | 1.1093 → 1.1720 |
| `c512_256b_t12` | 3/3 | 295,436.1 → **299,468.5** | **+1.36%** | 3.583 → **3.570** (−0.36%, 2/3) | 4.617 → 4.763 (+3.15%, 1/3) | 6.505 → 7.693 (+18.26%, 1/3) | 37.233 → **36.883** (−0.94%, 3/3) | 92.58 → 92.78% | 3,135.58 → **3,099.17** (−1.16%, 2/3) | 365.90 → 386.44 (+5.62%) | 1.0556 → 1.1290 |
| `c512_1k_t8` | 1/3 | 242,035.2 → 240,556.8 | −0.61% | 4.479 → 4.562 (+1.84%, 1/3) | 5.554 → 5.570 (+0.29%, 1/3) | 7.203 → 7.743 (+7.50%, 1/3) | 36.639 → 36.898 (+0.71%, 0/3) | 89.07 → 88.45% | 3,680.15 → 3,677.35 (−0.08%, 2/3) | 630.42 → 641.00 (+1.68%) | 1.2222 → 1.3270 |
| `c16_1k` | 2/3 | 70,314.1 → **70,599.2** | +0.41% | 0.508 → **0.502** (−1.10%, 2/3) | 0.681 → **0.666** (−2.24%, 2/3) | 1.130 → **0.942** (−16.62%, 2/3) | 43.742 → 43.704 (−0.09%, 2/3) | 60.68 → 59.02% | 8,631.34 → **8,360.19** (−3.14%, 3/3) | 345.82 → 347.78 (+0.57%) | 1.2475 → 1.2542 |
| `pitr_c512_1k_512m_t8` | 1/3 | 226,016.6 → 226,123.3 | +0.05% | 5.559 → 5.552 (−0.12%, 1/3) | 39.126 → 39.133 (+0.02%, 1/3) | 52.885 → 54.763 (+3.55%, 1/3) | 41.617 → 41.586 (−0.08%, 1/3) | *incomplete*\* | *incomplete*\* | 848.29 → 849.72 (+0.17%) | 4.1259 → 4.3517 |

*\*All 6 PITR runs have `cpu_sample_incomplete = true` (`exited_wal_io_worker_count = 1–2` across segment rotations), so `worker_cpu_ns_per_op` is intentionally omitted from `runs.csv` rather than computed from the surviving segment worker alone.*

Per-rep TPS values (from `runs.csv`):
- `c512_1k_t12`: A `[271,005.2, 266,913.8, 267,352.2]`, B `[269,264.4, 273,010.1, 274,032.3]`
- `c512_256b_t12`: A `[295,936.4, 287,037.7, 303,334.2]`, B `[300,530.6, 292,796.0, 305,078.8]`
- `c512_1k_t8`: A `[243,071.1, 242,200.4, 240,834.1]`, B `[240,536.4, 243,388.4, 237,745.7]`
- `c16_1k`: A `[70,989.9, 71,479.9, 68,472.4]`, B `[71,076.6, 71,356.6, 69,364.5]`
- `pitr_c512_1k_512m_t8`: A `[226,755.5, 227,368.0, 223,926.4]`, B `[225,746.9, 226,096.7, 226,526.4]`

PITR watch item (`pitr_c512_1k_512m_t8`, per-rep):
- `P99.9 ms`: A `[39.563, 38.273, 39.543]` (`39.126` mean) vs B `[38.919, 38.879, 39.602]` (`39.133` mean, `+0.02%`, `1/3`)
- `Max ms`: A `[55.336, 46.979, 56.341]` (`52.885` mean) vs B `[56.212, 54.941, 53.137]` (`54.763` mean, `+3.55%`, `1/3`)

## Suite 2: Diagnostics (`--features bench`, 4 runs, `n = 1`)

> Diagnostic runs (`--profile --mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`) are strictly for internal attribution, not unprofiled throughput scores. Raw deltas, saturation fields, and complete 21-stage `worker_cpu` snapshots are archived in [`diag_counters.json`](diag_counters.json).
>
> **Instrumentation note**: `inflight_groups_mean` is **not yet instrumented** in `write-perf` (only `inflight_groups_max` is emitted). The runner leaves `inflight_groups_mean` empty in `runs.csv`.

### Un-sampled Batching, Completion & Saturation Counters

| Metric | `diag_c512_1k_t12` (A → B) | `Δ` | `diag_c512_256b_t12` (A → B) | `Δ` |
| --- | ---: | ---: | ---: | ---: |
| Diag TPS | 237,392.7 → 233,540.7 | −1.62% | 256,372.5 → 256,926.5 | +0.22% |
| `completion_ns_per_cqe` (`worker_cpu`) | 2,992.74 → **2,097.01 ns** | **−29.9%** | 2,065.91 → **1,575.35 ns** | **−23.7%** |
| `completion_ns / retired_ticket` (`worker_cpu`)* | 430.08 → 419.62 ns | −2.4% | 433.21 → **355.81 ns** | −17.9% |
| `completion` share of `worker_cpu` | 8.56% → **7.49%** | −1.07 pp | 8.43% → **7.07%** | −1.36 pp |
| `retire_ns_per_ticket` (`worker_cpu`) | 564.60 → 590.47 ns | +4.6% | 546.09 → 552.91 ns | +1.2% |
| `data_sqes_submitted` | 45,148 → 57,133 | +26.5% | 65,701 → 74,385 | +13.2% |
| `DATA SQEs / 1,000 ops` | 95.06 → 122.26 | +28.6% | 128.07 → 144.70 | +13.0% |
| `frames / SQE` | 3.6463 → 2.8667 | −21.4% | 1.2294 → 1.1746 | −4.5% |
| `fsync_sqe_count` (`fdatasync`) | 11,246 → 12,371 | +10.0% | 13,805 → 14,615 | +5.9% |
| `tickets / group` (solo-inclusive)† | 42.32 → 37.85 | −10.6% | 37.23 → 35.24 | −5.3% |
| `worker_solo_deferred_data_frames` | 1,042 → 1,559 | +49.6% | 767 → 861 | +12.3% |
| `queue_empty` submits | 99.86% → 99.92% | — | 99.99% → 99.99% | — |
| `inflight_tickets` mean / max | 102.39 / 512 → 93.23 / 512 | — | 91.14 / 446 → 85.93 / 465 | — |
| `inflight_groups_max` (`mean`: uninstrumented) | 36 → 31 | — | 37 → 55 | — |
| `outstanding_write_sqes_max` | 37 → 32 | — | 38 → 56 | — |
| `worker_group_slot_waits` | 0 → 0 | — | 0 → 0 | — |
| `placement_ns / ticket` (un-sampled) | 698.17 → 709.57 ns | +1.6% | 581.00 → 618.75 ns | +6.5% |
| `encode_ns / frame` (un-sampled) | 1,245.77 → 1,248.42 ns | +0.2% | 1,282.29 → 1,252.84 ns | −2.3% |
| `worker_deferred_allocator_busy_retries` | 820 → 670 | −18.3% | 1,072 → 1,291 | +20.4% |
| `extent_pending_stalls` (wait ms) | 226 (6.43) → 332 (6.38) | — | 168 (2.15) → 201 (2.39) | — |
| `hol_blocked_polls` (wall ms) | 637 (21.44) → 934 (22.06) | — | 1,011 (27.59) → 1,187 (25.84) | — |
| Sampled `cpu_ns / wall_ns` (busy%) | 94.72% → 95.08% | — | 95.10% → 95.43% | — |
| Idle `(wall − cpu) / loop` | 2,490.2 → 1,988.6 ns | −20.1% | 1,797.1 → 1,574.1 ns | −12.4% |
| `cal_ns` (`s_reads/loop`, `a_reads/loop`) | 247 (33.17, 6.51) → 238 (32.57, 5.66) | — | 247 (29.74, 3.15) → 267 (29.79, 3.07) | — |

*\*`completion_ns / retired_ticket` divides sampled `stages.completion.cpu_ns` by sampled `work.retired_tickets` (`n = 1` diag, subject to sampling skew).*
*†`tickets / group` above uses `(worker_packed_tickets + worker_solo_deferred_data_frames) / worker_fsync_sqe_count`, which is exact here because all runs in this suite are single-frame `wal_async_point` writes (`ops / fsync` is `42.23 → 37.77` on `1 KiB` and `37.16 → 35.17` on `256 B`). Verbatim `runs.csv` preserves the original run's `packed_tickets / fsync` column (`42.2268 → 37.7258` / `37.1701 → 35.1782`). `run_r6a_ab_z3.py` has been updated for future runs to prefer an un-sampled `worker_placed_tickets` counter when available and otherwise fall back to `ops / fsync` so solo tickets are not omitted and multi-frame workloads remain accurate.*

### Full 21-Stage Worker CPU Attribution (Arm A → Arm B, sorted by `1 KiB` Arm B share)

| Stage (`denom`) | `1 KiB` A % (`ns/u`) | `1 KiB` B % (`ns/u`) | `Δ(ns/u)` | `256 B` A % (`ns/u`) | `256 B` B % (`ns/u`) | `Δ(ns/u)` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `placement` (`placed_tickets`) | 13.21% (`791.8`) | 13.22% (`831.2`) | +5.0% | 11.68% (`670.2`) | 11.78% (`741.6`) | +10.7% |
| `retirement` (`retired_tickets`) | 11.23% (`564.6`) | 10.53% (`590.5`) | +4.6% | 10.62% (`546.1`) | 10.98% (`552.9`) | +1.2% |
| `ring_submit` (`data_sqes`) | 9.68% (`6,580.6`) | 10.50% (`5,934.2`) | −9.8% | 10.24% (`5,275.0`) | 10.36% (`4,947.3`) | −6.2% |
| `durability` (`durability_groups`) | 8.57% (`19,979.4`) | 8.84% (`18,858.6`) | −5.6% | 10.12% (`19,061.4`) | 10.31% (`18,388.9`) | −3.5% |
| `loop_glue` (`sampled_loops`) | 6.90% (`3,081.4`) | 8.03% (`3,088.0`) | +0.2% | 8.94% (`3,117.7`) | 9.44% (`3,105.7`) | −0.4% |
| `completion` (`cqes`) | 8.56% (`2,992.7`) | **7.49%** (`2,097.0`) | **−29.9%** | 8.43% (`2,065.9`) | **7.07%** (`1,575.3`) | **−23.7%** |
| `encode` (`placed_frames`) | 7.15% (`1,242.1`) | 6.99% (`1,266.0`) | +1.9% | 3.31% (`1,333.2`) | 3.21% (`1,290.4`) | −3.2% |
| `wakeup` (`wakeups`) | 6.10% (`306.4`) | 5.90% (`330.7`) | +7.9% | 6.54% (`336.4`) | 6.81% (`342.9`) | +1.9% |
| `deferred_poll_glue` (`sampled_loops`) | 4.01% (`1,791.6`) | 4.60% (`1,768.0`) | −1.3% | 5.05% (`1,763.2`) | 5.41% (`1,779.8`) | +0.9% |
| `digest` (`retired_tickets`) | 5.26% (`264.2`) | 4.42% (`247.8`) | −6.2% | 5.29% (`272.1`) | 5.20% (`261.8`) | −3.8% |
| `buffer_recycle` (`buffer_recycles`) | 2.72% (`391.5`) | 2.87% (`396.6`) | +1.3% | 1.59% (`436.8`) | 1.61% (`418.4`) | −4.2% |
| `extent` (`placed_tickets`) | 2.66% (`159.7`) | 2.85% (`179.4`) | +12.3% | 2.48% (`142.5`) | 2.52% (`158.7`) | +11.4% |
| `other` (`sampled_loops`) | 2.17% (`968.7`) | 2.62% (`1,008.0`) | +4.1% | 2.77% (`964.9`) | 2.94% (`967.5`) | +0.3% |
| `command_drain` (`sampled_loops`) | 2.59% (`1,158.2`) | 2.56% (`985.5`) | −14.9% | 2.95% (`1,027.9`) | 2.81% (`922.9`) | −10.2% |
| `sqe_stage` (`data_sqes`) | 3.06% (`2,082.5`) | **2.30%** (`1,300.5`) | **−37.5%** | 2.75% (`1,418.6`) | **2.30%** (`1,097.3`) | **−22.7%** |
| `incoming_reorder` (`incoming_tickets`) | 2.21% (`130.8`) | 2.04% (`127.6`) | −2.4% | 2.45% (`138.5`) | 2.30% (`145.8`) | +5.3% |
| `cq_reap` (`cqes`) | 1.14% (`397.0`) | 1.33% (`372.2`) | −6.3% | 1.48% (`362.2`) | 1.58% (`353.1`) | −2.5% |
| `group_build` (`groups_built`) | 1.07% (`727.0`) | 1.23% (`698.3`) | −3.9% | 1.25% (`642.9`) | 1.38% (`658.2`) | +2.4% |
| `group_enqueue` (`groups_enqueued`) | 1.20% (`819.1`) | **1.15%** (`649.3`) | **−20.7%** | 1.44% (`740.0`) | **1.23%** (`587.6`) | **−20.6%** |
| `poll` (`empty_cq_polls`) | 0.50% (`730.4`) | 0.47% (`654.0`) | −10.5% | 0.62% (`674.2`) | 0.73% (`742.8`) | +10.2% |
| `stamp` (`placed_frames`) | 0.03% (`4.7`) | 0.04% (`7.4`) | +58.6% | 0.01% (`3.6`) | 0.02% (`7.0`) | +97.0% |

## Suite 3: Release `perf` (`--no-default-features`, `cpu-clock:u -F 397 --call-graph dwarf,8192`)

`perf-worker-self.txt` reports `--comms wal-io-worker --no-children`; normalized weights (`norm_user`) divide by the sum of `[.]` user-space self samples (unwound kernel/missing-stack samples are excluded from `user_sum`).

| Category | `1 KiB` A self (`norm_user`) | `1 KiB` B self (`norm_user`) | `256 B` A self (`norm_user`) | `256 B` B self (`norm_user`) |
| --- | ---: | ---: | ---: | ---: |
| User-space self sum (`samples`) | `8.96%` (`3K`) | `7.78%` (`4K`) | `8.11%` (`4K`) | `7.42%` (`4K`) |
| `RandomState::hash_one::<&RequestId>` | `0.33%` (`3.68%`) | **`0.00%`** | `0.10%` (`1.23%`) | **`0.00%`** |
| `Sip13Rounds::write` | `0.28%` (`3.12%`) | **`0.00%`** | `0.14%` (`1.73%`) | **`0.00%`** |
| **Total HashMap / Sip / AHash** *(excl. `crc32fast`)* | **`0.92%` (`10.27%`)** | **`0.21%` (`2.70%`)** | **`0.40%` (`4.93%`)** | **`0.16%` (`2.16%`)** |
| **Total Allocator** (`libc` + `__rustc::__rdl_`/`__rust_`) | `0.29%` (`3.24%`) | `0.34%` (`4.37%`) | `0.33%` (`4.07%`) | `0.37%` (`4.99%`) |
| — `libc.so.6 cfree` | `0.23%` (`2.57%`) | `0.28%` (`3.60%`) | `0.23%` (`2.84%`) | `0.25%` (`3.37%`) |
| — `libc.so.6 malloc` | — | `0.02%` (`0.26%`) | `0.02%` (`0.25%`) | `0.06%` (`0.81%`) |

Remaining `HashMap` / `RawTable` symbols in Arm B:
- `1 KiB` B (`0.21%` self / `2.70%` norm user): `RawTable<(RequestId, OwnedWrite)>::remove` (`0.05%`), `RawTable<(u64, WalV7Reservation)>::remove` (`0.05%`), `RawTable<(u64, WalV7ResourceCharge)>::remove` (`0.05%`), `HashMap<GroupId, GroupState>` (`0.02%`), `HashMap<RequestId, OwnedWrite>` (`0.02%`), `RawIterRange<(GroupId, GroupState)>` (`0.02%`).
- `256 B` B (`0.16%` self / `2.16%` norm user): `RawIterRange<(GroupId, GroupState)>` (`0.06%`), `RawTable<(u64, WalV7Reservation)>::remove` (`0.04%`), `HashMap<RequestId, OwnedWrite>` (`0.02%`), `HashMap<u64, GroupId, ahash::RandomState>` (`0.02%`), `RawTable<(u64, WalV7ResourceCharge)>::remove` (`0.02%`).

*Note on `RawIterRange<(GroupId, GroupState)>` attribution*: In `kv-engine/src/wal/parallel/worker.rs`, `enqueue_group` performs two full-map `self.groups.values().any(...)` scans (`worker.rs:2102, 2108`), whereas `finish_completed_groups_into` runs `self.group_order.retain(...)` (`worker.rs:3515`) with per-element `HashMap::get` lookups. `RawIterRange<(GroupId, GroupState)>` is therefore more likely coming from the two `self.groups.values().any(...)` scans in `enqueue_group` rather than from `group_order.retain()` in Completion; this `perf` report cannot directly attribute it to Completion's `group_order` scan.

Top remaining `wal-io-worker` symbols on `1 KiB` Arm B (`perf_c512_1k_t12_b_r1`):
1. `flush_durable_batch` — `0.51%` (`6.56%` norm user)
2. `_blake3_compress_in_place_avx512` — `0.47%` (`6.04%`)
3. `run_worker_loop::<WalV8DataBuffer>` — `0.40%` (`5.14%`)
4. `libc.so.6 cfree` — `0.28%` (`3.60%`)
5. `WalV8ParallelCoordinator::try_read_progress_ring_admitted` — `0.28%` (`3.60%`)
6. `sha2::sha256::x86::digest_blocks` — `0.28%` (`3.60%`)
7. `retire_durable_batch_with_data_credits_using_scratch` — `0.26%` (`3.34%`)
8. `SegQueue<DeferredDataTicket>::pop` — `0.23%` (`2.96%`)

## Next Steps

Keep **R6a** (PR #892) as-is; it delivered measurable Release TPS (`+1.37%` / `+1.36%`), lower `worker_cpu_ns_per_op` (`−2.24%` / `−1.16%`), and completely eliminated SipHash-1-3 from the worker loop. After observing batching shrinkage across #872, #889, and #893, the revised priority order is:

| Priority | Item | Scope |
| --- | --- | --- |
| **1 — R6c** | `writev` & Group Commit batching efficiency | Decouple worker CPU speed from I/O submission/batching so faster workers stop shrinking `frames/SQE` and `tickets/group` (and multiplying `fdatasync` / DATA SQEs per 1,000 ops). |
| **2 — R6a-2** | Eliminate full scans in Completion & Enqueue | Remove both the per-CQE `group_order.retain()` scan (`worker.rs:3515`) and the two `self.groups.values().any(...)` overlap scans in `enqueue_group` (`worker.rs:2102, 2108`). |
| **3 — R6b** | `IOSQE_IO_LINK` & `setup_defer_taskrun()` | Independently evaluate linking `FrontierWrite` + `Fsync(DATASYNC)` (with short-write, chained-cancel, and error-propagation audit) and `setup_defer_taskrun()`. |
| **4 — R7** | `wakeup` & per-ticket lock | Reduce `wakeup` overhead and per-ticket `cell.payload` mutex locking in `TicketProgressRing::update_placed_cell`. |
| **5 — RFC** | Single-WAL multi-worker | Hardware scaling design with batching efficiency as a core acceptance criterion. |

Instrumentation follow-ups for future runners: emit `inflight_groups_mean` (alongside `inflight_groups_max`) and an un-sampled `worker_placed_tickets` counter in `write-perf`.
