# RFC 041 Z3 Fixed `L=2, W=1024, P=4, C1024` `--tokio-threads` Sweep Report (`T=6/8/10/12/14`, 2026-12-29)

Clean 25-run single-NVMe experiment on `main` commit
`93decd6c275e81946805a2d60d34b290f2684d40` (post-PR #945), holding `L=2`,
`W_total=1024` (`512/lane`), `P=4`, and `C=1024` fixed while sweeping
`--tokio-threads` across `6`, `8`, `10`, `12` (previous benchmark setting), and
`14`.

- **Matrix**: 25 runs total, zero source patches (`source_patch_sha256: null`):
  - `release`: 5 arms (`A=6`, `B=8`, `C=10`, `D=12`, `E=14`) × 4
    counterbalanced rounds (`ABCDE`, `BCDEA`, `CDEAB`, `DEABC`) = **20 runs**
    (`--no-default-features`, `--measurement-secs 2`)
  - `diag`: 5 arms (`A=6`, `B=8`, `C=10`, `D=12`, `E=14`) × 1 run each =
    **5 runs** (`--features bench`, `--profile`,
    `--mutex-lock-sample-every 64`,
    `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`, `--measurement-secs 2`)
- **Archive**: verified off-repo (`tsweep-l2p4-z3.tgz`, 70 KiB, SHA-256
  `7532814abca5eadc59c444d28cb43cacf06ab3f8afbaeab667e67ac442cad43e`),
  `summary.json` `complete: true` (`25/25`), `remote-exit.json` `failed: false`,
  all 25 `{result.json, run-metadata.json}` pairs verified with `rc = 0`, zero
  incomplete CPU samples (`cpu_sample_incomplete: false` on all 25 runs),
  exact `wal_io_worker_count == 2` and `tokio_active_worker_count == T` on all
  25 runs, and valid `wal_pipeline` + `mutex_lock_diagnostics` on all 5 `diag`
  runs.

## Executive Summary

**Scaling `--tokio-threads` produces a sharp inverted-U peaking at `T=10`
(`407,023 TPS`, `+6.19%` over `T=12`, `4/4` wins, `−12.68%` CPU/op): `T < 10`
scales strongly with Tokio worker CPU (`+41.17%` TPS from `T=6` to `T=10`),
while `T >= 12` regresses alongside rising CPU/op, surging involuntary context
switches, and longer diagnostic `mvcc_sequencer` hold times — consistent with
host CPU oversubscription, scheduling interference, cache coherency, and/or
lock contention, which remain hypotheses to isolate via affinity and lock
experiments.**

1. **`T=6 → T=8 → T=10` scales strongly with Tokio worker CPU:**
   - `T=6 → T=8`: **`+24.26%` TPS** (`288.3k → 358.3k`), Tokio CPU
     `518.5% → 686.4%` (`86.4% → 85.8%` per worker), P99 `6.150 → 4.827 ms`.
   - `T=8 → T=10`: **`+13.60%` TPS** (`358.3k → 407.0k`), Tokio CPU
     `686.4% → 846.3%` (`85.8% → 84.6%` per worker), P99 `4.827 → 3.957 ms`.
   - Total `T=6 → T=10` gain: **`+41.17%` TPS** while per-worker Tokio
     utilization stays steady (`86.4% → 84.6%`).
   - At `T=10`, this single-NVMe `L=2, W_total=1024, P=4, C1024` workload
     breaks **`400k TPS`** (**`407,023.3 TPS` mean**, range `402,103–413,146`)
     with **zero production code changes**.
2. **`T=10 → T=12 → T=14` actively degrades throughput and efficiency:**
   - `T=12` (previous benchmark setting) drops **`−5.83%`** vs `T=10`
     (`407.0k → 383.3k TPS`; `T=10` beats `T=12` in **`4/4`** paired rounds,
     `+6.191%`), while process CPU/op jumps **`+14.53%`**
     (`25.726 → 29.463 µs/op`), average Tokio utilization per worker drops
     `84.63% → 77.59%`, `involuntary_ctx_switches` jumps **`2.45×`**
     (`38,988 → 95,648`), and `voluntary_ctx_switches` rises **`+26.02%`**
     (`471,165 → 593,750`).
   - `T=14` drops **`−9.83%`** vs `T=10` (`407.0k → 367.0k TPS`, `−4.245%` vs
     `T=12`, `0/4` wins), CPU/op jumps **`+22.21%`** (`25.726 → 31.440 µs/op`),
     per-worker Tokio utilization falls to **`68.48%`**, and
     `involuntary_ctx_switches` explodes **`4.24×`** (`38,988 → 165,483`).
   - Meanwhile, `T=10` also achieves the highest NVMe bandwidth and IOPS
     (`1,433.8 MiB/s`, `123,311 IOPS`, `QD 2.782`, `util 92.50%`,
     `await 0.022 ms`) and lowest P50 (`2.436 ms`) / P99 (`3.957 ms`) / P99.9
     (`4.855 ms`).
3. **Diagnostic `mutex_lock_diagnostics` observations (with instrumentation
   caveats and corrected lock nesting):**
   - In the 5 `--profile --mutex-lock-sample-every 64` runs (`n=1`,
     `--features bench`), `mvcc_sequencer` estimated hold time saturates
     near `~81–82%` of the 2-second measurement window at `T >= 10`
     (`1,026.3 ms [51.3%] → 1,352.9 ms [67.6%] → 1,619.6 ms [81.0%] →
     1,636.8 ms [81.8%] → 1,646.1 ms [82.3%]`). Because this share is measured
     under diagnostic instrumentation (`−6–10%` TPS vs `release`), **it cannot
     be directly extrapolated into an uninstrumented Release serial TPS
     ceiling.**
   - Per-op `mvcc_sequencer` hold time climbs monotonically across the entire
     sweep: **`1.887 → 2.032 → 2.221 → 2.350 → 2.442 µs/op` (`+29.41%`)**.
     `hold_p50` remains **`2,048 ns` through `T=12`** and doubles to
     **`4,096 ns` at `T=14`**, while `hold_p99` doubles from **`8,192 ns`
     (`T=6..10`) to `16,384 ns` starting at `T=12`** (`T=12` and `T=14`).
   - Verified against `mvcc.rs`, `leader.rs`, and `parallel.rs`:
     `resource_ledger_admission` (`0.251–0.273 µs/op`) executes **outside**
     `mvcc_sequencer` (in `prepare_native_point()` before acquiring
     `write_lock`), and `v8_frontier_allocator_admission` (`0.152–0.182 µs/op`)
     is nested **inside** `v8_coordinator_state_admission`
     (`0.792–0.948 µs/op`), not additive with it.
   - Across `T=10 → T=14`, the nested `v8_coordinator_state_admission` hold
     grows only **`+35 ns/op`** (`0.913 → 0.948 µs/op`), whereas the outer
     `mvcc_sequencer` portion outside `v8_coordinator_state_admission`
     (including waiting on `v8_coordinator_state_admission`,
     `check_lane_routable`, `SystemTime::now()` / `next_pitr_recorded_at`,
     `reserve_commit_ts`, and validation/instrumentation) grows **`+186 ns/op`**
     (`1.308 → 1.494 µs/op`), while `fdatasync_mean_us` climbs
     `33.62 → 35.38 → 39.80 µs`. Together with the `2.45×–4.24×` surge in
     `involuntary_ctx_switches` (from `T` active Tokio workers + `2`
     `wal-io-worker` + `io_uring` kernel workers + `2` extent threads + `1`
     background thread competing for 16 vCPUs), **scheduling interference, CPU
     oversubscription, cache-coherency traffic, and lock/spin contention remain
     competing hypotheses** not yet separated experimentally.
   - **Next steps (updated priority):**
     - Standardize future Z3 `L=2` benchmarks at **`L=2, W_total=1024, P=4, T=10`**.
     1. Audit and shrink the **`mvcc_sequencer` critical section** (what of
        the `2.221 µs/op` at `T=10` can move outside the global lock).
     2. Evaluate **CPU affinity** isolation between `wal-io-worker` and Tokio
        workers on 16 vCPUs.
     3. **`SkipList`** insert optimization.
     4. **WAL encoding** optimization.

## 1. Release Sweep (`--no-default-features`, 4 Counterbalanced Rounds per Arm)

| Arm | `T` | TPS Mean | TPS Range | Δ TPS vs `D` (Wins) | P50 (ms) | P95 (ms) | P99 (ms) | Δ P99 vs `D` (Wins) | P99.9 (ms) | Max (ms) | CPU µs/op | Δ CPU vs `D` | WAL % | Tokio % (Avg/Core) | Max Core % | All % | `vctx` | `ivctx` | RSS (MiB) | Write MiB/s | IOPS | B/op | QD | Await (ms) | Util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 6 | 288,326.6 | 286k–291k | -24.78% (0/4) | 3.542 | 5.297 | 6.150 | +53.90% (0/4) | 7.197 | 8.730 | 23.812 | -19.18% | 146.91% | 518.46% (86.4%) | 86.93% | 680.47% | 361,933 | 5,732 | 712.8 | 1,149.5 | 110,863.4 | 4,181 | 2.443 | 0.022 | 88.42% |
| `B` | 8 | 358,280.3 | 352k–362k | -6.53% (0/4) | 2.809 | 4.228 | 4.827 | +20.80% (0/4) | 5.394 | 6.403 | 24.487 | -16.89% | 165.67% | 686.36% (85.8%) | 86.42% | 867.45% | 416,318 | 12,510 | 877.5 | 1,332.9 | 122,479.5 | 3,901 | 2.730 | 0.022 | 91.83% |
| **`C`** | **10** | **407,023.3** | **402k–413k** | **+6.19% (4/4)** | **2.436** | 3.420 | **3.957** | **-0.98% (1/4)** | **4.855** | 6.721 | **25.726** | **-12.68%** | **175.17%** | **846.25% (84.6%)** | 85.33% | 1,038.86% | 471,165 | 38,988 | 992.3 | **1,433.8** | **123,311.1** | 3,694 | 2.782 | 0.022 | 92.50% |
| `D` | 12 | 383,292.3 | 377k–388k | - | 2.612 | 3.364 | 3.996 | - | 5.067 | 6.829 | 29.463 | - | 172.19% | 931.14% (77.6%) | 78.47% | 1,121.69% | 593,750 | 95,648 | 935.0 | 1,335.8 | 110,859.6 | 3,655 | 2.475 | 0.022 | 89.98% |
| `E` | 14 | 367,020.3 | 361k–372k | -4.25% (0/4) | 2.738 | 3.532 | 4.387 | +9.79% (0/4) | 5.649 | 6.875 | 31.440 | +6.71% | 168.12% | 958.75% (68.5%) | 69.27% | 1,144.78% | 667,804 | 165,483 | 897.3 | 1,256.7 | 97,273.0 | 3,590 | 2.231 | 0.023 | 87.61% |

## 2. Diagnostic `--profile --mutex-lock-sample-every 64` WAL & NVMe (`--features bench`, `n=1`)

| Arm | `T` | TPS | P99 (ms) | CPU µs/op | WAL % | Tokio % | `sync_count` | `ops/sync` | `fsync/1k` | `fdatasync` (µs) | `frontier` (µs) | Grant Batches / Grants | Max Inflight/L | Event-Sampled Occ/L | Max SQEs | Write MiB/s | IOPS | QD | Util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 6 | 271,877.3 | 6.563 | 25.927 | 157.61% | 526.39% | 36,036 | 15.09 | 66.258 | 29.34 | 35.02 | 0 / 0 | 512 | 53.90 | 29 | 1,048.6 | 92,184.8 | 2.038 | 88.32% |
| `B` | 8 | 332,817.1 | 5.162 | 26.997 | 173.01% | 700.73% | 37,433 | 17.79 | 56.227 | 31.31 | 35.96 | 3 / 11 | 389 | 55.22 | 36 | 1,194.6 | 99,061.8 | 2.255 | 90.46% |
| `C` | 10 | 364,620.2 | 3.906 | 29.104 | 181.24% | 855.13% | 36,405 | 20.03 | 49.920 | 33.62 | 37.52 | 87 / 189 | 512 | 53.61 | 83 | 1,251.7 | 97,810.5 | 2.236 | 91.05% |
| `D` | 12 | 348,144.6 | 3.988 | 32.412 | 179.40% | 925.64% | 34,631 | 20.12 | 49.713 | 35.38 | 39.09 | 156 / 317 | 471 | 54.38 | 35 | 1,188.8 | 90,623.4 | 2.042 | 88.39% |
| `E` | 14 | 336,935.3 | 4.267 | 34.387 | 175.54% | 957.38% | 31,658 | 21.29 | 46.960 | 39.80 | 41.33 | 143 / 273 | 392 | 57.74 | 29 | 1,135.6 | 81,576.3 | 1.825 | 87.38% |

*`mvcc_publication` and `v8_data_submission` reported `0` acquisitions across all 5 `diag` runs on this multi-lane path.*

## 3. Diagnostic Hot Mutex Summary (`--mutex-lock-sample-every 64`, 2 s window)

| Lock | `T` | Acq | Contended % | Est. Wait (ms) | Est. Hold (ms) | Est. Hold (µs/op) | Wait p50 / p95 / p99 (ns) | Hold p50 / p95 / p99 (ns) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mvcc_sequencer` | 6 | 545,415 | 24.577% | 417.057 | 1,026.268 | 1.887 | 128 / 2,048 / 32,768 | 2,048 / 4,096 / 8,192 |
| `mvcc_sequencer` | 8 | 667,556 | 27.947% | 641.018 | 1,352.927 | 2.032 | 128 / 4,096 / 32,768 | 2,048 / 4,096 / 8,192 |
| `mvcc_sequencer` | 10 | 731,084 | 32.224% | 881.610 | 1,619.631 | 2.221 | 128 / 4,096 / 32,768 | 2,048 / 4,096 / 8,192 |
| `mvcc_sequencer` | 12 | 698,557 | 31.769% | 847.823 | 1,636.829 | 2.350 | 256 / 4,096 / 32,768 | 2,048 / 4,096 / 16,384 |
| `mvcc_sequencer` | 14 | 676,154 | 30.763% | 1,026.987 | 1,646.088 | 2.442 | 256 / 8,192 / 32,768 | 4,096 / 4,096 / 16,384 |
| `v8_coordinator_state_admission` | 6 | 545,415 | 8.967% | 106.522 | 430.882 | 0.792 | 64 / 512 / 4,096 | 1,024 / 2,048 / 2,048 |
| `v8_coordinator_state_admission` | 8 | 667,556 | 9.245% | 122.980 | 565.044 | 0.849 | 64 / 512 / 2,048 | 1,024 / 2,048 / 2,048 |
| `v8_coordinator_state_admission` | 10 | 731,084 | 10.630% | 141.915 | 666.069 | 0.913 | 128 / 512 / 2,048 | 1,024 / 2,048 / 2,048 |
| `v8_coordinator_state_admission` | 12 | 698,557 | 11.567% | 151.733 | 659.997 | 0.947 | 64 / 512 / 4,096 | 1,024 / 2,048 / 2,048 |
| `v8_coordinator_state_admission` | 14 | 676,154 | 10.040% | 155.850 | 638.821 | 0.948 | 64 / 512 / 4,096 | 1,024 / 2,048 / 2,048 |
| `resource_ledger_admission` | 6 | 546,433 | 6.093% | 109.000 | 144.865 | 0.266 | 128 / 512 / 4,096 | 256 / 512 / 512 |
| `resource_ledger_admission` | 8 | 668,722 | 5.314% | 133.773 | 167.004 | 0.251 | 128 / 256 / 4,096 | 256 / 512 / 512 |
| `resource_ledger_admission` | 10 | 732,303 | 6.304% | 228.259 | 198.846 | 0.273 | 128 / 512 / 16,384 | 256 / 512 / 1,024 |
| `resource_ledger_admission` | 12 | 699,716 | 5.655% | 193.861 | 184.496 | 0.265 | 128 / 512 / 16,384 | 256 / 512 / 512 |
| `resource_ledger_admission` | 14 | 677,260 | 4.937% | 179.670 | 179.476 | 0.266 | 128 / 256 / 16,384 | 256 / 512 / 512 |
| `resource_ledger_retire` | 6 | 36,038 | 7.829% | 9.502 | 120.231 | 0.221 | 128 / 512 / 4,096 | 4,096 / 16,384 / 16,384 |
| `resource_ledger_retire` | 8 | 37,434 | 5.822% | 9.741 | 143.524 | 0.216 | 128 / 512 / 16,384 | 4,096 / 16,384 / 16,384 |
| `resource_ledger_retire` | 10 | 36,405 | 8.099% | 12.929 | 182.830 | 0.251 | 128 / 512 / 16,384 | 4,096 / 16,384 / 32,768 |
| `resource_ledger_retire` | 12 | 34,631 | 9.815% | 9.009 | 173.687 | 0.249 | 128 / 512 / 4,096 | 4,096 / 16,384 / 32,768 |
| `resource_ledger_retire` | 14 | 31,658 | 9.939% | 7.753 | 168.568 | 0.250 | 128 / 512 / 8,192 | 4,096 / 16,384 / 32,768 |
| `v8_frontier_allocator_admission` | 6 | 545,415 | 1.056% | 36.749 | 82.764 | 0.152 | 64 / 128 / 256 | 256 / 256 / 512 |
| `v8_frontier_allocator_admission` | 8 | 667,556 | 1.151% | 47.535 | 114.082 | 0.171 | 64 / 128 / 256 | 256 / 512 / 512 |
| `v8_frontier_allocator_admission` | 10 | 731,084 | 1.208% | 57.954 | 132.474 | 0.182 | 64 / 256 / 512 | 256 / 512 / 512 |
| `v8_frontier_allocator_admission` | 12 | 698,557 | 1.302% | 52.402 | 122.166 | 0.175 | 64 / 128 / 512 | 256 / 512 / 512 |
| `v8_frontier_allocator_admission` | 14 | 676,154 | 0.833% | 49.962 | 118.913 | 0.176 | 64 / 128 / 256 | 256 / 512 / 512 |
| `resource_ledger` | 6 | 16,285 | 7.905% | 4.223 | 7.480 | 0.014 | 128 / 512 / 16,384 | 512 / 1,024 / 1,024 |
| `resource_ledger` | 8 | 18,640 | 6.552% | 2.439 | 7.827 | 0.012 | 128 / 512 / 4,096 | 512 / 1,024 / 1,024 |
| `resource_ledger` | 10 | 19,493 | 10.561% | 5.225 | 9.572 | 0.013 | 128 / 512 / 16,384 | 512 / 1,024 / 1,024 |
| `resource_ledger` | 12 | 18,527 | 5.208% | 2.813 | 8.783 | 0.013 | 128 / 128 / 2,048 | 512 / 1,024 / 1,024 |
| `resource_ledger` | 14 | 17,676 | 5.818% | 3.916 | 8.904 | 0.013 | 128 / 512 / 16,384 | 512 / 1,024 / 1,024 |

*Lock nesting (verified from `mvcc.rs`, `leader.rs`, `parallel.rs`):
`resource_ledger_admission` (`0.251–0.273 µs/op`) executes outside
`mvcc_sequencer` (in `prepare_native_point()` before `write_lock`), and
`v8_frontier_allocator_admission` (`0.152–0.182 µs/op`) is nested inside
`v8_coordinator_state_admission` (`0.792–0.948 µs/op`). Across
`T=6, 8, 10, 12, 14`, `v8_coordinator_state_admission` accounts for `42.0%`,
`41.8%`, `41.1%`, `40.3%`, and `38.8%` of outer `mvcc_sequencer` hold, leaving
`1.095`, `1.183`, `1.308`, `1.403`, and `1.494 µs/op` in the outer
`mvcc_sequencer` region (including waiting on
`v8_coordinator_state_admission`).*

## Host, Builds & Cleanup

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,664 KiB RAM) |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Single NVMe `/dev/nvme1n1` (`ext4 rw,noatime`, mdadm RAID0 stopped and reformatted prior to runs) |
| Source commit | `93decd6c275e81946805a2d60d34b290f2684d40` (clean, no patch) |
| `release` binary | `--locked --release --no-default-features --bin write-perf` (`sha256: 12969cdb68f5...`, bit-identical to PR #944/#945) |
| `bench` binary | `--locked --release --features bench --bin write-perf` (`sha256: ac8f01268817...`, bit-identical to PR #944/#945) |
| Cloud lifecycle | Isolated VPC/subnet with `/32` SSH rule; destroyed cleanly via `terraform destroy` (`5 destroyed`) after local archive verification; all 6 `gcloud` resource checks returned clean/empty |

## Caveats

1. **Tokio thread naming**: on Tokio 1.52, each run spawns `T` active
   `tokio-rt-worker` threads plus `2` idle (`0.0%` CPU) blocking-pool threads
   sharing the `tokio-rt-worker` comm prefix (`tokio_worker_count == T + 2`).
   The runner explicitly verifies `tokio_active_worker_count == T` (threads
   with `cpu_pct >= 1.0`) and `wal_io_worker_count == 2` on every run.
2. **`diag` instrumentation overhead (`n = 1` per arm)**: `--features bench
   --profile --mutex-lock-sample-every 64` lowers TPS `~6–10%` relative to
   `release` (`364.6k` vs `407.0k` at `T=10`); use `release` for throughput/P99
   scores and `diag` for relative lock/WAL trends. Estimated wait/hold totals
   are scaled from 1-in-64 sampling and percentiles are log2 upper bounds.
3. **`v8_inflight_occ_mean_per_lane`** is an event-sampled mean across ticket
   events (`v8_inflight_tickets_event_sampled_occupancy_sum / samples`), not a
   time-weighted steady-state occupancy.
4. **`mvcc_publication` and `v8_data_submission`** reported `0` acquisitions on
   this multi-lane path, so they are omitted from the Section 3 table.
5. **Single host topology**: the `T=10` optimum is measured on this 16-vCPU
   `z3-highmem-16-highlssd` host with `L=2`; different vCPU counts or lane
   counts may shift the peak.

## Files in This Directory

- `README.md` — this report.
- `runs.csv`, `sweep_summary.json`, `summary.json`, `host-metadata.json`,
  `builds.json`, `plan.json` — run data and provenance.
- `run_tsweep_z3.py` — verbatim 25-run sweep runner script (includes the
  `cargo_env` metadata PATH fix noted in PR #945 review).
