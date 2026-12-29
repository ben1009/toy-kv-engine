# RFC 041 Z3 Fixed `L=2, P=4` Total-Window Sweep Report (`W=256/512/1024/2048`, 2026-12-29)

Clean 60-run single-NVMe experiment on `main` commit
`e803ccefbae942df2012277bcfcb569c98afaf82` (post-PR #943/#944), holding
`L=2` and `P=4` fixed while sweeping total ticket window `W_total` across
`256`, `512`, `1024`, and `2048` (`W/lane = 128, 256, 512, 1024`).

- **Matrix**: 60 runs total, zero source patches (`source_patch_sha256: null`):
  - `release`: `C512`, `C1024`, `C2048` × 4 arms (`A/B/C/D`) × 4 Latin-square
    counterbalanced rounds (`ABCD`, `BCDA`, `CDAB`, `DABC`) = **48 runs**
    (`--no-default-features`, `--measurement-secs 2`)
  - `diag`: `C512`, `C1024`, `C2048` × 4 arms (`A/B/C/D`) = **12 runs**
    (`--features bench`, `--profile`, `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`,
    `--measurement-secs 2`)
- **Archive**: verified off-repo (`w-sweep-l2p4-z3.tgz`, 108 KiB, SHA-256
  `bc2de08e59e805946bbba991af4747a100d07a754b8966553fa769e05fc8199d`),
  `summary.json` `complete: true` (`60/60`), `remote-exit.json` `failed: false`,
  all 60 `{result.json, run-metadata.json}` pairs verified with `rc = 0` and
  all 12 `diag` runs reporting valid `sync_count`, `commit_groups`, and
  `v8_inflight_tickets_max`.

## Executive Summary

**Widening `W` creates a sharp binary cliff at `W_total >= C` that eliminates
credit-queue tail latency (`P99` drops `−13.4%` at `C1024` and `−32.8%` at
`C2048`, `4/4` wins each) — but does NOT break the `~386k TPS` plateau.**

1. **Credit queueing collapses `99.9%` at `W_total >= C`, yet TPS moves only
   `+0.5%` to `+1.7%`:**
   - Across `C512`, `C1024`, and `C2048`, whenever `W_total < C`, `diag` records
     **`35,901–124,756` credit grant batches (`525k–682k` grants/2s,
     `93.4–162.2 µs` grant-to-poll latency)** and saturates
     `v8_inflight_tickets_max` at `W/lane`.
   - The moment `W_total >= C`, `v8_credit_grant_batches` drops to **`0–142`**
     and Release P99 plunges:
     - `C1024`: `W=512 → 1024` cuts P99 **`4.654 → 4.030 ms` (`−13.41%`,
       `4/4` wins)** while TPS changes only **`+0.56%`** (`383.5k → 385.7k`).
     - `C2048`: `W=512 → 2048` cuts P99 **`9.977 → 6.703 ms` (`−32.81%`,
       `4/4` wins)** while TPS rises only **`+1.72%`** (`377.8k → 384.3k`).
   - In the `diag` runs where `v8_credit_grant_batches` drops to **`0`**
     (`C512` `W=1024/2048` and `C1024` `W=2048`, `349.6k–361.4k TPS` under
     `--features bench`), credit queuing is eliminated; in the matching
     uninstrumented `release` cells (which do not report grant counters),
     throughput still remains capped at **`379.6k–386.1k TPS`**. Inferring
     zero/near-zero credit queueing in `release` from the matching `diag`
     regime, **credit exhaustion is NOT the `~386k TPS` ceiling.**
2. **Event-sampled mean inflight stays capped at `~52–62` tickets/lane
   regardless of `W/lane` (`128 → 1024`):**
   - `v8_inflight_occ_mean_per_lane` (an event-sampled mean across ticket
     events, not a time-weighted steady-state average) barely moves across an
     `8×` window sweep: `52.28–54.45/lane` (`C512`), `53.38–59.54/lane`
     (`C1024`), and `55.25–61.51/lane` (`C2048`).
   - Passing `W_total >= C` removes bursty FIFO credit waiting (`64`-grant cap,
     `93–162 µs` grant-to-poll lag), which **reduces group-commit batching**:
     - `ops/sync` drops from **`23.8–26.0` (`W_total < C`)** to
       **`19.7–20.7` (`W_total >= C`)**.
     - `fsync/1k ops` rises from **`38.5–42.1`** to **`48.3–50.9`**.
     - `wal-io-worker` CPU rises from **`155–160%`** to **`171–175%`**
       (Release), and NVMe write IOPS jump **`+40–54%`** (`~75–79k → ~109–117k`,
       `util 80–83% → 90–92%`, `B/op 3,387–3,423 → 3,639–3,717`).
3. **Competing bottleneck hypotheses and next optimization step:**
   - **Credit exhaustion is NOT the `~386k TPS` ceiling** — Credit queueing
     (`W_total < C`) drives the `C1024`/`C2048` **P99 tail**, NOT the steady
     throughput ceiling (and likely explains how faster turnaround can nudge P99
     up when `W_total <= C`).
   - **Three domains are heavily active simultaneously at `W_total >= C`:** on
     this 16-vCPU host configured with 12 Tokio workers, Release runs show
     Tokio workers at **`~922–934%` of `1200%`**, WAL I/O workers at
     **`~171–175%` of `200%`**, and NVMe device utilization at **`~90–92%`**.
     CPU utilization, average QD (`2.48–2.62` at `W_total >= C`; `1.74–2.62`
     across the full sweep), and write await (`0.022–0.024 ms`) alone cannot
     rule out serialized critical sections, worker submission cadence, or
     device-side limits.
   - **Tokio CPU efficiency is a candidate hypothesis — not yet proven to be
     the sole ceiling:** alongside serialized critical sections, worker
     submission cadence, and device-side limits, `tokio-rt-worker` CPU
     efficiency (`29.2–29.8 µs/op` total CPU/op) remains a leading hypothesis
     based on the verified PR #942/#944 frame-pointer `perf` profiles:
     1. **`SkipList::search_position` + `libc 0x19838d` (`insert_internal`)**
        (`~8.9%` combined self CPU on `tokio-rt-worker`, `~2.30 µs` stage time)
     2. **WAL encoding (`_blake3_compress_in_place_avx512` `~6.0%`,
        `crc32fast::baseline` `~1.6%`, `AdmittedWalV8Batch::encode` alloc)**
     3. **`InlineOrDetach` / async wrapper overhead (`~7.8%`) and
        `RawMutex::lock_slow` (`~5.4%`)**.
   - **Recommended next diagnostic (before editing SkipList or production
     code):** run a fixed `L=2, W_total=1024 (512/lane), P=4, C1024`
     `--tokio-threads` sweep (`6, 8, 10, 12, 14`) measuring TPS, P99, Worker
     CPU, Tokio CPU, lock wait, and SSD IOPS/util. If TPS scales with Tokio
     threads, prioritize frontend CPU; if `T=8..14` stays flat, focus on
     serialized shared paths and worker cadence.
   - Additionally, `W_total < C` shows a clear **batching-vs-tail trade-off**:
     if `W_total >= C` is used for tail latency, modest FRONTIER coalescing
     could reclaim the `ops/sync` (`20 → 25`) and `−10–15 pp` `wal-io-worker`
     CPU savings without re-introducing `150 µs` credit-queue stalls.

## 1. Release Sweep (`--no-default-features`, 4 Counterbalanced Rounds per Cell)

| Cell | Arm | `W_total` (`W/L`) | TPS Mean | TPS Range | Δ TPS vs `B` (Wins) | P50 (ms) | P99 (ms) | Δ P99 vs `B` (Wins) | P99.9 (ms) | CPU µs/op | WAL % | Tokio % | RSS (MiB) | Write MiB/s | IOPS | B/op | QD | Await (ms) | Util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512` | `A` | 256 (128) | 379,663.1 | 377k–383k | -0.63% (2/4) | 1.271 | 2.701 | +5.51% (0/4) | 3.349 | 29.736 | 164.54% | 938.68% | 921.8 | 1,265.1 | 87,686.5 | 3,494 | 2.00 | 0.023 | 85.03% |
| `C512` | `B` | 512 (256) | 382,072.5 | 375k–387k | - | 1.276 | **2.560** | - | 3.311 | 29.538 | 173.44% | 928.11% | 927.7 | 1,340.1 | 113,754.1 | 3,678 | 2.55 | 0.022 | 91.26% |
| `C512` | `C` | 1024 (512) | 379,588.9 | 378k–380k | -0.65% (2/4) | 1.277 | 2.613 | +2.07% (0/4) | 3.338 | 29.827 | 174.94% | 929.82% | 922.3 | 1,345.6 | 116,864.3 | 3,717 | 2.62 | 0.022 | 92.20% |
| `C512` | `D` | 2048 (1024) | **385,782.8** | 383k–389k | +0.97% (2/4) | 1.257 | 2.600 | +1.56% (2/4) | 3.375 | 29.162 | 174.80% | 922.39% | 937.3 | 1,357.2 | 116,478.5 | 3,689 | 2.60 | 0.022 | 91.23% |
| `C1024` | `A` | 256 (128) | 372,778.3 | 371k–376k | -2.81% (0/4) | 2.722 | 5.253 | +12.87% (0/4) | 6.129 | 30.168 | 159.74% | 938.98% | 910.6 | 1,220.2 | 78,071.1 | 3,432 | 1.80 | 0.023 | 82.37% |
| `C1024` | `B` | 512 (256) | 383,548.5 | 380k–388k | - | 2.578 | 4.654 | - | 5.515 | 29.402 | 160.36% | 942.53% | 936.2 | 1,251.9 | 79,453.4 | 3,423 | 1.84 | 0.023 | 82.93% |
| `C1024` | `C` | 1024 (512) | 385,711.9 | 382k–388k | +0.56% (3/4) | 2.597 | **4.030** | **-13.41%** (4/4) | 5.005 | 29.397 | 172.48% | 934.02% | 940.9 | 1,344.5 | 111,833.2 | 3,655 | 2.52 | 0.022 | 90.67% |
| `C1024` | `D` | 2048 (1024) | **386,094.1** | 383k–390k | +0.66% (2/4) | 2.597 | **4.083** | **-12.27%** (4/4) | 5.690 | 29.332 | 174.81% | 930.86% | 942.8 | 1,358.4 | 115,444.4 | 3,689 | 2.58 | 0.022 | 91.89% |
| `C2048` | `A` | 256 (128) | 375,078.2 | 372k–378k | -0.72% (1/4) | 5.384 | 10.432 | +4.56% (0/4) | 11.540 | 29.935 | 159.07% | 939.51% | 924.4 | 1,220.4 | 75,994.6 | 3,412 | 1.76 | 0.023 | 81.38% |
| `C2048` | `B` | 512 (256) | 377,816.2 | 373k–385k | - | 5.354 | 9.977 | - | 11.127 | 29.735 | 155.24% | 943.88% | 931.0 | 1,222.3 | 75,184.9 | 3,393 | 1.80 | 0.024 | 80.14% |
| `C2048` | `C` | 1024 (512) | 379,719.5 | 377k–381k | +0.50% (3/4) | 5.371 | **8.568** | **-14.12%** (4/4) | 9.823 | 29.464 | 156.77% | 937.50% | 936.5 | 1,226.5 | 74,417.0 | 3,387 | 1.74 | 0.024 | 81.27% |
| `C2048` | `D` | 2048 (1024) | **384,311.1** | 380k–387k | **+1.72%** (3/4) | 5.280 | **6.703** | **-32.81%** (4/4) | 7.636 | 29.262 | 171.24% | 925.78% | 946.4 | 1,333.7 | 109,099.7 | 3,639 | 2.48 | 0.022 | 89.76% |

## 2. Diagnostic `--profile` Sweep (`--features bench`, 1 Run per Cell)

| Cell | Arm | `W_total` (`W/L`) | TPS | P99 (ms) | Grant Batches | Grants | Max Batch | Grant→Poll (µs) | Max Inflight/L | Event-Sampled Occ/L | `sync_count` | `ops/sync` | `fsync/1k` | `fdatasync` (µs) | `frontier` (µs) | Max SQEs | Write MiB/s | IOPS | QD | Util % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512` | `A` | 256 (128) | 358,837.7 | 2.720 | 35,901 | 525,082 | 64 | 93.35 | 128 | 54.45 | 30,235 | 23.75 | 42.11 | 36.79 | 42.79 | 33 | 1,158.0 | 67,720.8 | 1.60 | 82.64% |
| `C512` | `B` | 512 (256) | 360,178.4 | 2.625 | **57** | **104** | 4 | 46.61 | 256 | 52.69 | 35,573 | 20.26 | 49.37 | 34.04 | 38.78 | 55 | 1,229.6 | 94,236.7 | 2.16 | 89.99% |
| `C512` | `C` | 1024 (512) | 361,367.8 | 2.567 | **0** | **0** | 0 | - | 299 | 54.05 | 35,448 | 20.40 | 49.03 | 34.24 | 38.71 | 53 | 1,229.1 | 92,688.3 | 2.10 | 89.77% |
| `C512` | `D` | 2048 (1024) | 354,848.6 | 2.712 | **0** | **0** | 0 | - | 308 | 52.28 | 36,115 | 19.66 | 50.87 | 33.58 | 38.38 | 43 | 1,224.6 | 96,876.6 | 2.21 | 91.84% |
| `C1024` | `A` | 256 (128) | 347,889.2 | 5.501 | 69,170 | 655,971 | 64 | 121.25 | 128 | 53.64 | 29,234 | 23.81 | 42.00 | 36.50 | 43.17 | 24 | 1,118.6 | 63,688.5 | 1.50 | 78.84% |
| `C1024` | `B` | 512 (256) | 353,191.9 | 4.884 | 91,962 | 626,212 | 64 | 144.25 | 256 | 59.54 | 28,387 | 24.89 | 40.17 | 37.26 | 43.65 | 53 | 1,129.4 | 61,978.3 | 1.47 | 78.65% |
| `C1024` | `C` | 1024 (512) | 361,236.2 | 4.059 | **83** | **159** | 11 | 57.34 | 341 | 55.45 | 34,929 | 20.69 | 48.32 | 34.62 | 38.96 | 36 | 1,227.4 | 90,947.6 | 2.07 | 89.89% |
| `C1024` | `D` | 2048 (1024) | 349,578.3 | 4.124 | **0** | **0** | 0 | - | 537 | 53.38 | 35,441 | 19.74 | 50.67 | 35.07 | 38.61 | 73 | 1,202.0 | 93,543.1 | 2.15 | 91.96% |
| `C2048` | `A` | 256 (128) | 345,870.3 | 11.246 | 111,108 | 670,853 | 64 | 154.40 | 128 | 55.25 | 28,146 | 24.58 | 40.68 | 37.76 | 44.12 | 22 | 1,108.0 | 61,238.2 | 1.45 | 78.83% |
| `C2048` | `B` | 512 (256) | 350,098.2 | 10.422 | 124,756 | 681,616 | 64 | 146.74 | 256 | 61.51 | 26,941 | 25.99 | 38.47 | 38.29 | 45.03 | 29 | 1,112.2 | 59,001.0 | 1.43 | 77.89% |
| `C2048` | `C` | 1024 (512) | 339,384.9 | 9.314 | 120,138 | 644,705 | 64 | 162.21 | 512 | 59.21 | 28,285 | 24.00 | 41.67 | 36.39 | 42.97 | 24 | 1,092.4 | 62,131.2 | 1.45 | 79.46% |
| `C2048` | `D` | 2048 (1024) | 357,419.1 | 6.890 | **142** | **254** | 9 | 60.30 | 423 | 56.59 | 34,594 | 20.67 | 48.39 | 34.49 | 39.51 | 49 | 1,207.1 | 87,965.9 | 2.02 | 88.05% |

*Across all 12 `diag` runs: `commit_groups == sync_count` (exact 1:1), `sync_coalesce_wait_calls == 0`, `v8_ticket_window_full_wait_count == 0`, `native_async_credit_wait_count == 0`, and `native_preparation_wait_count == 0`.*

## Host, Builds & Cleanup

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,676 KiB RAM) |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Single NVMe `/dev/nvme1n1` (`ext4 rw,noatime`, mdadm RAID0 stopped and reformatted prior to runs) |
| Source commit | `e803ccefbae942df2012277bcfcb569c98afaf82` (clean, no patch) |
| `release` binary | `--locked --release --no-default-features --bin write-perf` (`sha256: 12969cdb68f5...`, `54.12 s` — bit-identical to PR #944 Arm `B_release`) |
| `bench` binary | `--locked --release --features bench --bin write-perf` (`sha256: ac8f01268817...`, `48.31 s` — bit-identical to PR #944 Arm `B_bench`) |
| Cloud lifecycle | Isolated VPC/subnet with `/32` SSH rule; destroyed cleanly via `terraform destroy` (`5 destroyed`) after local archive verification; all 6 `gcloud` resource checks returned empty |

## Caveats

1. **`native_async_credit_wait_count` and `native_preparation_wait_count` are
   `0` on multi-lane**: in current code (`kv-engine/src/lsm_storage/native_write.rs`),
   `record_native_async_credit_wait_ns` is only wired on the single-lane path.
   Multi-lane credit queuing is observed through `v8_credit_grant_batches`,
   `v8_credit_grants`, `v8_credit_grant_batch_max`, and
   `v8_credit_grant_to_poll_ns` inside `wal/v8/parallel.rs`.
2. **`diag` uses `--features bench --profile` (`n = 1` per cell)**, which
   lowers TPS ~5–10% relative to `release`; use `release` for throughput and
   P99 comparisons, and `diag` for mechanistic regime transitions.
3. **`v8_inflight_tickets_max` and `v8_inflight_occ_mean_per_lane`** reflect
   per-lane events folded into the shared `WriteProfile`; specifically,
   `v8_inflight_occ_mean_per_lane` is computed as
   `v8_inflight_tickets_event_sampled_occupancy_sum / v8_inflight_tickets_event_sampled_occupancy_samples`,
   so it is an event-sampled mean across ticket events rather than a
   time-weighted steady-state occupancy. `ops/sync` is total
   `ops / (sum of lane sync_count)`.

## Files in This Directory

- `README.md` — this report.
- `runs.csv`, `sweep_summary.json`, `summary.json`, `host-metadata.json`,
  `builds.json`, `plan.json` — run data and provenance.
- `run_wsweep_z3.py` — verbatim 60-run sweep runner script.
