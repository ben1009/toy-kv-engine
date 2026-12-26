# Z3 Single-SSD R3 Retirement A/B & Worker CPU Attribution Report (PR #886)

Same-host 38-run A/B evaluation on a GCP `z3-highmem-16-highlssd` VM (single Local NVMe SSD `/dev/nvme1n1`) comparing:

- **Arm A (`4a04dce0`)**: PR #884 R2 baseline (single-lookup `finish_durable_batches` with `CachedAnchor`, no `items` repack buffer; `extracted` and `batch_ops` still use per-call `SmallVec<16>` buffers).
- **Arm B (`20eedc59`)**: PR #886 R3 (worker-owned reusable `WalV8RetirementScratch` / `WalV7RetirementScratch` `Vec` buffers for `extracted` and `batch_ops` with RAII `ClearVecGuard` cleanup and `#[cfg(feature = "bench")]` `retire_extracted_grows` / `retire_batch_ops_grows` counters).

See [PR #885](../z3-v8-step3-pr884-retire-r2-ab-20261226/README.md) for R2, [PR #883](../z3-v8-step3-pr882-retire-r1-ab-20261226/README.md) for R1, and [PR #881](../z3-v8-worker-cpu-20261226/README.md) for the initial worker CPU attribution report.

## Executive Summary

1. **R3 eliminated per-batch retirement heap spills and delivered clean Release gains across nearly every cell**:
   - `extracted_spills` and `batch_ops_spills` dropped from **`9,204` (`1 KiB`) / `11,443` (`256 B`)** to **`0` / `0`**, with only **`3` total heap capacity growths** per buffer (`99.97%–99.98%` zero-alloc reuse across `10,680–13,524` owner batches per `2s`).
   - Release throughput (3 interleaved A/B pairs) improved on **`c512_1k_t12` (`+1.71%`, 2/3; P99 `−3.30%`, Max `−16.85%`)**, **`c512_256b_t12` (`+0.89%`, 3/3; peak `309,189.7` TPS, P99 `−2.24%`, Max `−11.49%`, `cpu/op −1.21%`)**, **`c16_1k` (`+0.81%`, 3/3; `cpu/op −1.32%`)**, and **`c512_1k_t8` (`+0.19%`, 2/3; Max `−11.06%`)**, with **`pitr_c512_1k_512m_t8`** flat (`−0.25%`, 1/3; P99 `−0.82%`, RSS `−20.1 MiB`).
   - Both signals watched from PR #885 improved: `c16_1k` won **3/3** on TPS (`+0.81%`) and `cpu/op` (`−1.32%`), while `c512_256b_t12` won **3/3** on TPS (`+0.89%`) and **2/3** on P99 (mean `−2.24%`: Rep 1 `3.624 → 3.665 ms`, Rep 2 `3.594 → 3.430 ms`, Rep 3 `3.585 → 3.466 ms`).
   - In Suite 3 Release `perf`, `SmallVec::truncate` disappeared completely on Arm B for both `1 KiB` (`0.05% → 0.00%`) and `256 B` (`0.02% → 0.00%`).
2. **Saturation, in-flight load, and SSD headroom (`C512 T12`)**:
   - **Worker CPU saturation**: `wal-io-worker` sampled `cpu_ns / wall_ns` is **`95.47%–96.00%`**, idle `(wall - cpu) / loop` is only **`1.5–2.1 µs`**, and `poll` is **`0.43%–0.64%`** (`0.29–0.33` empty CQ polls/loop), supporting near single-core CPU saturation.
   - **In-flight load**: `inflight_tickets` averages **`91–110`** (max **`415–512`**, zero `worker_group_slot_waits`), showing substantial concurrent in-flight load; however, average inflight count alone does not prove the worker ready queue is continuously non-empty.
   - **SSD headroom**: `dev_avg_qd` of **`0.95–1.00`** in diagnostics (`1.02–1.08` in Release pure WAL) at **`594–656 MiB/s`** (`1 KiB`) and **`313–358 MiB/s`** (`256 B`) cannot by itself prove SSD headroom under `fdatasync` latency constraints. Overall, current evidence favors a single-core Worker CPU bottleneck, while remaining SSD headroom still requires independent verification.
3. **R3 cleanly closes the Retirement series**:
   - After eliminating the 3rd repack buffer (R1), redundant `HashMap` lookups (R2), and `extracted`/`batch_ops` heap spills (R3), remaining `retirement` CPU (`12.37%` / `12.18%`, `560.8` / `545.1 ns/ticket`) is dominated by mutex/hash-table/drop logic (`flush_durable_batch`, `RawTable::remove`, `drop_glue<WalV7Reservation>`).
   - The largest remaining single-core slices are **`placement` (`13.40%` / `11.96%`)**, **`other` (`11.32%` / `14.85%`)**, **`ring_submit` (`9.44%` / `10.03%`)**, **`durability` (`8.61%` / `10.32%`)**, **`completion` (`8.23%` / `8.04%`)**, **`encode` (`8.15%` / `3.55%`)**, and **`wakeup` (`6.57%` / `6.71%`)**.

## Environment & Provenance

- **Host**: `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, `131,895,684 KiB` RAM, kernel `7.0.0-1022-gcp`, `x86_64`
- **Storage**: Single Local NVMe SSD `/dev/nvme1n1 ext4 rw,noatime` (`nvme1n1`; initial bootstrap `/dev/md127` RAID0 was stopped, superblocks zeroed, and `/dev/nvme1n1` reformatted directly before benchmarking). `run_r3_ab_z3.py` rejects `md*`/`dm-*` mount sources and enforces `ext4` + `noatime`.
- **CPU affinity**: `effective_cpus = [0..15]` and `rc = 0` verified on **`38/38`** runs.
- **Source commits** (clean detached checkouts, `source_patch_sha256: null`):
  - Arm A: `4a04dce0cbe5c3b07ff541dad6381624f41b5061`
  - Arm B: `20eedc590529dc44f37b9cf3952d651ecae1801f`
- **Builds** (`CARGO_PROFILE_RELEASE_DEBUG=1`, `CARGO_PROFILE_RELEASE_STRIP=none`; see `builds.json`):
  - `a_release` (`--no-default-features`): `sha256=7a077f21c5b5aa10b2661a55aebbbbad328ae1f56d536e7bf6079cd4182ffa9e` (`58.48s`)
  - `b_release` (`--no-default-features`): `sha256=4b208c5084cc6b496c7ed0ec0b147ed291b9085688b4e115f903e01dd4257c2c` (`47.79s`)
  - `a_bench` (`--features bench`): `sha256=2e53af792fab21b580ee59c8117966336cd31e7c8242ddddf6c729754a41e893` (`52.15s`)
  - `b_bench` (`--features bench`): `sha256=a2b35665c4dae32a5f62b8f08cd7549dd978e7222d82856f734693bb69d9e1cc` (`51.9s`)
- **Runner**: `run_r3_ab_z3.py` (38 planned / 38 completed runs, `rc = 0`; `builds.json`, `runs.csv`, and `summary.json` copied verbatim from the verified archive).
- **Verified archive (retained locally off-repo)**: `step3-r3-ab-z3-results.tar.gz` (`117K`, `sha256sum = c9bcacd8ad1743bc5c11b1c57ac012dede39224d4265612b73c3256959c1e08b`; `complete: true`, `failed: false`, `runs_started: 38`, `38/38` `result.json` + `run-metadata.json` verified `rc = 0`, `4/4` `perf-worker-self.txt` reports OK).
- **Cloud cleanup verification**: `terraform destroy` reported `Destroy complete! Resources: 5 destroyed.`; all 5 `gcloud` checks (`instances`, `disks`, `firewalls`, `networks`, `subnets`) returned empty.

## Suite 1: Release A/B (`--no-default-features`, 30 runs, 3 interleaved pairs)

Pure WAL cells run on a `1 GiB` segment (`2 GiB` target SST, `warmup = 0s`, `measurement = 2s`). `pitr_c512_1k_512m_t8` runs on a `512 MiB` segment (`512 MiB` target SST, `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`, `warmup = 2s`, `measurement = 10s`).

| Cell | Wins (B) | TPS (A → B) | `Δ` TPS | P99 (ms) | P99.9 (ms) | Max (ms) | `cpu/op` (µs) | Worker CPU% | Worker µs/op | SSD BW (MiB/s) | Avg QD |
| --- | ---: | --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- |
| `c512_1k_t12` | 2/3 | 265,176.1 → **269,723.5** | **+1.71%** | 4.23 → **4.09** (−3.30%) | 5.55 → 5.41 (−2.64%) | 8.30 → **6.90** (−16.85%) | 41.04 → 41.10 (+0.15%) | 90.93 → 91.13% | 3.430 → **3.379** (−1.5%) | 648.61 → 655.97 (+1.13%) | 1.0647 → 1.0772 |
| `c512_256b_t12` | **3/3** | 301,059.0 → **303,738.7** | **+0.89%** | 3.60 → **3.52** (−2.24%) | 4.69 → 4.56 (−2.87%) | 6.60 → **5.84** (−11.49%) | 36.66 → **36.22** (−1.21%) | 93.21 → 92.80% | 3.097 → **3.056** (−1.3%) | 358.11 → 352.53 (−1.56%) | 1.0420 → 1.0207 |
| `c512_1k_t8` | 2/3 | 241,579.2 → 242,045.8 | +0.19% | 4.49 → 4.48 (−0.30%) | 5.64 → 5.43 (−3.72%) | 7.62 → **6.78** (−11.06%) | 36.78 → 36.67 (−0.29%) | 89.52 → 89.72% | 3.706 → 3.707 | 628.60 → 626.98 (−0.26%) | 1.2354 → 1.2370 |
| `c16_1k` | **3/3** | 69,323.2 → **69,882.5** | **+0.81%** | 0.50 → 0.51 (+0.55%) | 0.69 → 0.67 (−2.50%) | 1.10 → 1.05 (−4.09%) | 44.56 → **43.98** (−1.32%) | 60.06 → 60.69% | 8.663 → 8.684 | 340.73 → 344.08 (+0.99%) | 1.2788 → 1.2684 |
| `pitr_c512_1k_512m_t8` | 1/3 | 227,805.8 → 227,233.4 | −0.25% | 5.58 → 5.53 (−0.82%) | 38.79 → 38.91 (+0.33%) | 52.11 → 51.65 (−0.90%) | 41.41 → 41.48 (+0.16%) | 32.01 → 31.79%* | 1.405 → 1.399* | 850.93 → 850.39 (−0.06%) | 4.0623 → 4.0965 |

*\*PITR `wal_io_worker_cpu_pct` only covers the final surviving segment worker thread (`cpu_sample_incomplete: true` across segment rotations).*

Per-rep TPS values (from `runs.csv`):
- `c512_1k_t12`: A `[271,090.7, 263,691.0, 260,746.6]`, B `[265,499.0, 272,431.6, 271,239.9]`
- `c512_256b_t12`: A `[292,250.8, 305,375.4, 305,550.8]`, B `[294,972.8, 309,189.7, 307,053.7]`
- `c512_1k_t8`: A `[238,695.2, 244,126.9, 241,915.4]`, B `[242,254.7, 241,904.5, 241,978.3]`
- `c16_1k`: A `[68,763.6, 69,504.5, 69,701.4]`, B `[69,980.9, 69,622.3, 70,044.2]`
- `pitr_c512_1k_512m_t8`: A `[227,501.4, 228,317.5, 227,598.5]`, B `[225,937.0, 227,828.7, 227,934.5]`

## Suite 2: Diagnostics (`--features bench`, 4 runs, `n = 1`)

> Diagnostic runs (`--profile --mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`) are strictly for internal attribution, not unprofiled throughput scores.

### R3 Scratch Reuse & Counters

| Run ID | TPS | `ret_cpu%` | `ret_ns/ticket` | `batches` | `entries` | `ext_spills` | `ops_spills` | `ext_grows` | `ops_grows` | `items_spills` | `owner_sw` | `pin` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | 241,578.3 | 10.453% | 557.31 | 10,682 | 484,382 | 9,204 (86.2%) | 9,204 (86.2%) | — | — | 0 | 0 | 0 |
| `diag_c512_1k_t12_b_r1` | 239,816.0 | 12.369% | 560.82 | 10,680 | 480,910 | **0 (0.0%)** | **0 (0.0%)** | **3** | **3** | 0 | 0 | 0 |
| `diag_c512_256b_t12_a_r1` | 257,422.1 | 11.087% | 566.96 | 13,927 | 516,118 | 11,443 (82.2%) | 11,443 (82.2%) | — | — | 0 | 0 | 0 |
| `diag_c512_256b_t12_b_r1` | 265,309.1 | 12.182% | **545.07 (−3.9%)** | 13,524 | 531,876 | **0 (0.0%)** | **0 (0.0%)** | **3** | **3** | 0 | 0 | 0 |

### Worker Saturation, Idle Wait, Queue Backlog & SSD Headroom

| Metric | `diag_c512_1k_t12` (A → B) | `diag_c512_256b_t12` (A → B) |
| --- | --- | --- |
| Sampled `cpu_ns / wall_ns` (busy%) | `95.47%` → `95.77%` | `95.77%` → `96.00%` |
| Idle `(wall - cpu) / loop` | `2,121.4` → `2,047.1 ns` | `1,504.6` → `1,507.8 ns` |
| `poll` share / `empty_cq_polls / loop` | `0.43%` / `0.29` → `0.44%` / `0.29` | `0.60%` / `0.33` → `0.64%` / `0.31` |
| `inflight_tickets` mean / max | `110.31` / `512` → `109.09` / `512` | `91.44` / `415` → `97.44` / `432` |
| `inflight_groups_max` / `outstanding_write_sqes_max` | `46` / `47` → `35` / `36` | `38` / `39` → `37` / `38` |
| `native_async_credit_wait` (ms / count) | `131.85` / `483,900` → `125.52` / `480,403` | `148.12` / `515,614` → `111.43` / `531,380` |
| `worker_group_slot_waits` | `0` → `0` | `0` → `0` |
| SSD BW (`MiB/s`) / `dev_avg_qd` | `596.46` / `0.9956` → `594.29` / `0.9930` | `322.23` / `0.9968` → `312.93` / `0.9497` |
| Diag `cpu_ns / retired_ticket`* | `5,331.8` → `4,533.9` (−15.0%)* | `5,113.7` → `4,474.5` (−12.5%)* |

*\*Sampling-skew caveat (`n = 1` diag): in Arm B's sampled loops, `retired_tickets` increased `+21.6%` (`8,527 → 10,367` on `1 KiB`) and `+16.1%` (`10,378 → 12,044` on `256 B`) while `placed_tickets` moved `−5.3%` (`8,290 → 7,849`) and `+1.7%` (`9,174 → 9,334`). The unskewed Release `wal_io_worker_cpu_pct / TPS` metric (`n = 3`) is **`3.430 → 3.379 µs/op` (`−1.5%`)** on `1 KiB` and **`3.097 → 3.056 µs/op` (`−1.3%`)** on `256 B`.*

### Full 19-Stage Worker CPU Attribution (Arm A → Arm B, sorted by Arm B share)

| Stage (`denom`) | `1 KiB` A % (`ns/u`) | `1 KiB` B % (`ns/u`) | `Δ(ns/u)` | `256 B` A % (`ns/u`) | `256 B` B % (`ns/u`) | `Δ(ns/u)` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `placement` (`placed_tickets`) | 14.00% (`767.9`) | **13.40%** (`802.2`) | +4.5% | 12.21% (`706.1`) | **11.96%** (`690.5`) | −2.2% |
| `retirement` (`retired_tickets`) | 10.45% (`557.3`) | **12.37%** (`560.8`) | +0.6% | 11.09% (`567.0`) | **12.18%** (`545.1`) | −3.9% |
| `other` (`sampled_loops`) | 11.72% (`5,244.2`) | **11.32%** (`5,253.9`) | +0.2% | 15.71% (`5,359.7`) | **14.85%** (`5,369.9`) | +0.2% |
| `ring_submit` (`data_sqes`) | 9.90% (`6,837.1`) | **9.44%** (`6,889.1`) | +0.8% | 10.23% (`4,957.2`) | **10.03%** (`5,241.9`) | +5.7% |
| `durability` (`durability_groups`) | 8.07% (`20,044.3`) | **8.61%** (`19,733.5`) | −1.6% | 10.23% (`19,192.5`) | **10.32%** (`19,252.2`) | +0.3% |
| `completion` (`cqes`) | 8.73% (`3,074.5`) | **8.23%** (`3,144.7`) | +2.3% | 8.24% (`2,042.0`) | **8.04%** (`2,045.7`) | +0.2% |
| `encode` (`placed_frames`) | 9.25% (`1,477.6`) | **8.15%** (`1,423.5`) | −3.7% | 3.83% (`1,476.8`) | **3.55%** (`1,434.9`) | −2.8% |
| `wakeup` (`wakeups`) | 5.76% (`307.2`) | **6.57%** (`297.9`) | −3.0% | 6.33% (`323.8`) | **6.71%** (`300.2`) | −7.3% |
| `digest` (`retired_tickets`) | 4.82% (`257.0`) | **5.58%** (`253.2`) | −1.5% | 5.25% (`268.6`) | **6.17%** (`276.0`) | +2.8% |
| `sqe_stage` (`data_sqes`) | 3.10% (`2,144.0`) | 2.90% (`2,113.5`) | −1.4% | 2.94% (`1,423.4`) | 2.69% (`1,406.4`) | −1.2% |
| `buffer_recycle` (`buffer_recycles`) | 2.97% (`389.4`) | 2.78% (`388.6`) | −0.2% | 1.59% (`442.2`) | 1.55% (`442.8`) | +0.1% |
| `command_drain` (`incoming_tickets`) | 2.55% (`140.6`) | 2.70% (`161.7`) | +15.0% | 2.91% (`166.9`) | 3.03% (`174.4`) | +4.5% |
| `extent` (`placed_tickets`) | 2.75% (`151.0`) | 2.37% (`142.0`) | −5.9% | 2.37% (`137.2`) | 2.21% (`127.9`) | −6.8% |
| `incoming_reorder` (`incoming_tickets`) | 2.03% (`111.8`) | 1.86% (`111.1`) | −0.6% | 2.28% (`130.7`) | 2.13% (`122.5`) | −6.3% |
| `group_enqueue` (`groups_enqueued`) | 1.30% (`896.1`) | 1.22% (`887.9`) | −0.9% | 1.46% (`709.7`) | 1.28% (`687.8`) | −6.0% |
| `cq_reap` (`cqes`) | 1.02% (`359.8`) | 1.04% (`397.1`) | +10.4% | 1.40% (`347.9`) | 1.39% (`354.2`) | +1.8% |
| `group_build` (`groups_built`) | 1.11% (`764.4`) | 1.00% (`726.8`) | −4.9% | 1.30% (`629.1`) | 1.26% (`656.6`) | +4.4% |
| `poll` (`sampled_loops`) | 0.43% (`193.3`) | 0.44% (`206.1`) | +6.6% | 0.60% (`205.8`) | 0.64% (`229.8`) | +11.7% |
| `stamp` (`placed_frames`) | 0.03% (`4.1`) | 0.03% (`4.6`) | +11.9% | 0.01% (`4.3`) | 0.01% (`5.4`) | +26.3% |

### Owner Batch Length Histogram (`retire_owner_batch_len_hist`)

| Run ID | `1` | `2..=4` | `5..=8` | `9..=16` | `17..=32` | `33..=64` | `65..=128` | `129+` | `1..=64` | `1..=128` | `>16` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | 6 (0.1%) | 29 (0.3%) | 137 (1.3%) | 1,306 (12.2%) | 2,504 (23.4%) | **4,425 (41.4%)** | 2,104 (19.7%) | 171 (1.6%) | 78.7% | 98.4% | 86.2% |
| `diag_c512_1k_t12_b_r1` | 2 (0.0%) | 21 (0.2%) | 161 (1.5%) | 1,281 (12.0%) | 2,539 (23.8%) | **4,422 (41.4%)** | 2,098 (19.6%) | 156 (1.5%) | 78.9% | 98.5% | 86.3% |
| `diag_c512_256b_t12_a_r1` | 1 (0.0%) | 25 (0.2%) | 400 (2.9%) | 2,058 (14.8%) | **5,209 (37.4%)** | 4,341 (31.2%) | 1,779 (12.8%) | 114 (0.8%) | 86.4% | 99.2% | 82.2% |
| `diag_c512_256b_t12_b_r1` | 3 (0.0%) | 14 (0.1%) | 311 (2.3%) | 2,090 (15.5%) | 4,402 (32.5%) | **4,550 (33.6%)** | 1,999 (14.8%) | 155 (1.1%) | 84.1% | 98.9% | 82.1% |

### Retirement Mutex Hold & Wait Times (`mutex_lock_diagnostics`)

| Run ID | Lock | `acq` | `contended_est` | Avg hold µs | P50 / P99 hold ns | Est total hold ms | Est total wait ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_t12_a_r1` | `resource_ledger_retire` | 10,682 | 0 | 7.92 | 8,192 / 32,768 | 84.61 | 0.75 |
| `diag_c512_1k_t12_b_r1` | `resource_ledger_retire` | 10,680 | 0 | 8.58 | 8,192 / 32,768 | 91.62 | 0.71 |
| `diag_c512_1k_t12_a_r1` | `reservation_owner_retire` | 10,682 | 1,351 | 10.07 | 16,384 / 32,768 | 107.58 | 1.76 |
| `diag_c512_1k_t12_b_r1` | `reservation_owner_retire` | 10,680 | 1,158 | 10.49 | 16,384 / 32,768 | 112.02 | 2.30 |
| `diag_c512_1k_t12_a_r1` | `v8_ticket_resources_retire` | 21,364 | 320 | 1.89 | 2,048 / 16,384 | 40.31 | 2.03 |
| `diag_c512_1k_t12_b_r1` | `v8_ticket_resources_retire` | 21,360 | 128 | 2.03 | 2,048 / 16,384 | 43.43 | 2.67 |
| `diag_c512_256b_t12_a_r1` | `resource_ledger_retire` | 13,927 | 0 | 6.79 | 8,192 / 32,768 | 94.55 | 0.96 |
| `diag_c512_256b_t12_b_r1` | `resource_ledger_retire` | 13,524 | 0 | 6.89 | 8,192 / 32,768 | 93.18 | 0.98 |
| `diag_c512_256b_t12_a_r1` | `reservation_owner_retire` | 13,927 | 2,053 | 8.63 | 8,192 / 32,768 | 120.14 | 2.10 |
| `diag_c512_256b_t12_b_r1` | `reservation_owner_retire` | 13,524 | 2,051 | 8.78 | 16,384 / 32,768 | 118.75 | 2.18 |
| `diag_c512_256b_t12_a_r1` | `v8_ticket_resources_retire` | 27,854 | 128 | 1.55 | 2,048 / 4,096 | 43.28 | 2.66 |
| `diag_c512_256b_t12_b_r1` | `v8_ticket_resources_retire` | 27,048 | 192 | 1.67 | 2,048 / 8,192 | 45.21 | 2.57 |

## Suite 3: Release `perf` (`wal-io-worker` user-space self weight, `n = 1`)

User-space `cpu-clock:u` at `397 Hz` with `dwarf,8192` (~`4K` samples per run, `displayed_self_sum = 7.97%–9.39%`; `n = 1` per cell, so treat small shifts as directional).

| Run ID | Displayed self sum | `flush_durable_batch` raw (renorm) | `SmallVec::truncate` raw (renorm) | `v7::admission` retirement group raw (renorm) |
| --- | ---: | ---: | ---: | ---: |
| `perf_c512_1k_t12_a_r1` | 8.49% | 0.34% (4.00%) | 0.05% (0.59%) | 0.80% (9.42%) |
| `perf_c512_1k_t12_b_r1` | 9.39% | 0.61% (6.50%) | **0.00% (0.00%)** | 0.85% (9.05%) |
| `perf_c512_256b_t12_a_r1` | 7.97% | 0.63% (7.90%) | 0.02% (0.25%) | 0.93% (11.67%) |
| `perf_c512_256b_t12_b_r1` | 8.12% | 0.53% (6.53%) | **0.00% (0.00%)** | 0.98% (12.07%) |

Remaining Arm B retirement self weight consists of `flush_durable_batch` (`0.61%` / `0.53%`), `retire_durable_batch_with_data_credits_using_scratch` (`0.08%` / `0.27%`), `drop_glue` (`0.10%` / `0.12%`), and `RawTable::remove` (`0.03%` / `0.04%`).

## Next Steps

1. **Close the Retirement series** (`R1` → `R2` → `R3` eliminated the 3rd repack buffer, redundant `HashMap` lookups, and `extracted`/`batch_ops` heap spills).
2. **Continue single-worker optimization** (`1 KiB` Release worker cost is **`3,379 ns/op`**; reaching 350k TPS on one core requires **`≤ 2,857 ns/op`**, a further **`−15.4%`** reduction):
   - **R4 — `placement`** (`13.40%` / `11.96%`, `802.2` / `690.5 ns/ticket`): check per-ticket locking, repeated ring accesses, and batched state updates.
   - **R5 — decompose `other`** (`11.32%` / `14.85%`): attribute remaining loop overhead before optimizing.
   - **R6 — `io_uring` submit/durability/completion** (`~26%–28%` combined: `ring_submit` `9.44%` / `10.03%`, `durability` `8.61%` / `10.32%`, `completion` `8.23%` / `8.04%`): analyze fixed per-submit/per-reap costs.
   - **R7 — `wakeup`** (`6.57%` / `6.71%`, `297.9` / `300.2 ns/ticket`): reduce per-ticket wakeup overhead.
