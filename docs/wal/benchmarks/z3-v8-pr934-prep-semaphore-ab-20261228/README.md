# PR #934 Multi-Lane Global Preparation Semaphore Z3 A/B

**Verdict: Restoring the global preparation semaphore (`C/B`, `P=4` vs bypassed/unbounded) won 12/12 TPS pairs (`+6.51%` to `+9.07%`) and substantially mitigated the tail-latency regression vs unbounded `B` at `C512` (`P99 −38.03%`, 4/4; still `+2.66%` vs single-lane `A`) and `C1024` (`P99 −31.52%`, 4/4; `−9.20%` below `A`), while `C2048` P99 rose `+4.05%` vs `B` (`+19.86%` vs `A`).**
The `P` sweep (`P=4 / 6 / 8`) exhibits a clear inverted-U curve (`P=4` and `P=6` optimal; `P=8` collapses back below unbounded `B` at `C512` and `C1024`). `C/A` (`1.2278×–1.2520×`) and `D/A` (`1.2036×–1.2686×`) span **`1.2036×–1.2686×`**, entering RFC 041's `1.2–1.5×` zone ("optimize shared locks").

> **Confound disclosure (`.seal`):** Arm A (`L=1`) runs background incremental `.seal` threads, whereas M1 multi-lane Arms B/C/D/E (`L=2`) do not yet enable incremental `.seal`. Treat `C/B`, `D/B`, and `E/B` as clean single-variable `P`-enforcement comparisons; `C/A`, `D/A`, and `E/A` remain `.seal`-unmatched references.

## Experimental Matrix

Two clean locked Release binaries built from `before = d2c308d9e17cef1fbb7f02f37718bf38b736126e` (SHA-256 `25cd4499618780e1b223247c4819f4945795a277db1304e7cb7e6eb60c0ff35e`) and `after = 4c60f4f57e9f08013f34295961e156171ff7fe24` (PR #934, SHA-256 `676b2ac70838e9a638da6fb7ae6ee1aacf660d589904a05de1984337b2c900aa`), both with `--no-default-features --locked --release` and zero source patches.

| Arm | Build | Lanes (`L`) | `W` / Lane | Configured `P` | Effective `P` | Incremental `.seal` | `v8_header_flags` |
|---|---|---:|---:|---:|---|---|---:|
| **A** | `after` | 1 | 512 | 4 | `4` | On | `1` (`PACKED_DATA`) |
| **B** | `before` | 2 | 256 | 4 | Unbounded (bypassed) | Off | `3` (`PACKED_DATA \| MULTI_LANE`) |
| **C** | `after` | 2 | 256 | 4 | `4` | Off | `3` (`PACKED_DATA \| MULTI_LANE`) |
| **D** | `after` | 2 | 256 | 6 | `6` | Off | `3` (`PACKED_DATA \| MULTI_LANE`) |
| **E** | `after` | 2 | 256 | 8 | `8` | Off | `3` (`PACKED_DATA \| MULTI_LANE`) |

- **Release suite (60 runs):** 4 counterbalanced rounds (`[A,B,C,D,E]`, `[B,C,D,E,A]`, `[C,D,E,A,B]`, `[D,E,A,B,C]`) × 3 concurrency levels (`C512`, `C1024`, `C2048`), 2 s steady window, no warmup, 1 KiB values, 12 Tokio workers, 1 GiB segment / 2 GiB target SST, `latency-sample-every = 10`, CPUs 0–15.
- **Diagnostic perf suite (2 runs):** `perf_c1024_B` and `perf_c1024_C` (`cpu-clock:u`, `-F 397`, `--call-graph dwarf,8192`, 1.4 s attach). Diagnostic runs are excluded from throughput scores.

## Release Results (4-Round Means)

All values below are arithmetic means recomputed from [runs.csv](runs.csv). Latencies average per-run sampled percentiles. `Workers CPU` and `Tokio CPU` come from uninstrumented Release `/proc` snapshots.

| Concurrency | Arm | TPS Mean (min–max) | P50 / P99 / P99.9 / Max (ms) | Process µs/op | Peak RSS (MiB) | Workers CPU | Tokio CPU | WALs |
|---:|---|---:|---|---:|---:|---:|---:|---:|
| **C512** | **A** | 310,827.1 (306,679.8–317,432.3) | 1.634 / 2.538 / 3.250 / 4.345 | 34.74 | 834.91 | 91.58% (1) | 842.00% | 4 |
| **C512** | **B** | 351,731.2 (347,245.1–357,668.2) | 1.232 / 4.204 / 5.373 / 7.052 | 29.69 | 864.84 | 165.46% (2) | 851.43% | 3 |
| **C512** | **C** | **381,637.7** (375,119.5–387,937.8) | 1.270 / **2.605** / 3.445 / 4.398 | 30.04 | 937.12 | 172.93% (2) | 945.59% | 3 |
| **C512** | **D** | 374,113.2 (363,179.8–382,296.2) | 1.304 / 2.827 / 3.481 / 4.742 | 30.15 | 919.38 | 167.36% (2) | 933.16% | 3 |
| **C512** | **E** | 344,814.6 (343,106.3–346,693.7) | 1.400 / 3.235 / 3.870 / 4.946 | 31.02 | 849.54 | 160.84% (2) | 883.48% | 3 |
| **C1024** | **A** | 305,444.5 (303,033.7–307,475.3) | 3.278 / 5.033 / 6.029 / 7.536 | 37.56 | 826.33 | 90.63% (1) | 914.21% | 4 |
| **C1024** | **B** | 359,048.3 (349,516.8–364,618.1) | 2.492 / 6.673 / 7.595 / 9.229 | 29.01 | 886.45 | 166.27% (2) | 848.47% | 3 |
| **C1024** | **C** | 382,412.3 (376,385.0–391,741.9) | 2.591 / **4.570** / 5.329 / 6.462 | 30.10 | 942.91 | 160.77% (2) | 965.22% | 3 |
| **C1024** | **D** | **387,492.7** (378,265.0–394,596.2) | 2.544 / **4.699** / 5.493 / 6.717 | 29.53 | 956.83 | 166.43% (2) | 951.89% | 3 |
| **C1024** | **E** | 338,314.8 (333,350.6–344,582.3) | 2.903 / 5.724 / 6.602 / 8.178 | 31.47 | 838.74 | 157.22% (2) | 880.76% | 3 |
| **C2048** | **A** | 305,708.0 (303,899.5–307,715.9) | 6.639 / 8.261 / 9.009 / 10.726 | 37.25 | 834.20 | 90.95% (1) | 905.96% | 4 |
| **C2048** | **B** | 346,406.3 (344,552.7–348,256.8) | 5.787 / 9.516 / 11.033 / 13.672 | 29.42 | 863.56 | 163.57% (2) | 828.14% | 3 |
| **C2048** | **C** | **377,825.2** (373,700.2–381,768.6) | 5.328 / 9.902 / 10.919 / 12.365 | 30.22 | 941.23 | 155.04% (2) | 962.80% | 3 |
| **C2048** | **D** | 377,234.3 (374,566.7–380,076.0) | 5.379 / 9.787 / 11.113 / 13.123 | 30.00 | 940.79 | 153.97% (2) | 951.40% | 3 |
| **C2048** | **E** | 359,988.6 (355,612.5–364,580.3) | 5.751 / 11.214 / 13.493 / 17.019 | 30.36 | 898.94 | 161.70% (2) | 905.49% | 3 |

### Paired Ratios and Win Rates

| Concurrency | Comparison | TPS Ratio (Δ%) | TPS Wins | P99 Δ% | P99 Lower | P99.9 Δ% |
|---:|---|---:|---:|---:|---:|---:|
| **C512** | `C/B` | **1.0850× (+8.50%)** | 4/4 | −38.03% | 4/4 | −35.88% |
| **C512** | `D/B` | **1.0636× (+6.36%)** | 4/4 | −32.75% | 4/4 | −35.21% |
| **C512** | `E/B` | 0.9803× (−1.97%) | 0/4 | −23.06% | 4/4 | −27.96% |
| **C512** | `C/A` | **1.2278× (+22.78%)** | 4/4 | +2.66% | 1/4 | +6.00% |
| **C512** | `D/A` | **1.2036× (+20.36%)** | 4/4 | +11.40% | 0/4 | +7.10% |
| **C512** | `E/A` | 1.1093× (+10.93%) | 4/4 | +27.46% | 0/4 | +19.09% |
| **C1024** | `C/B` | **1.0651× (+6.51%)** | 4/4 | −31.52% | 4/4 | −29.84% |
| **C1024** | `D/B` | **1.0792× (+7.92%)** | 4/4 | −29.59% | 4/4 | −27.68% |
| **C1024** | `E/B` | 0.9423× (−5.77%) | 0/4 | −14.23% | 4/4 | −13.08% |
| **C1024** | `C/A` | **1.2520× (+25.20%)** | 4/4 | −9.20% | 4/4 | −11.61% |
| **C1024** | `D/A` | **1.2686× (+26.86%)** | 4/4 | −6.65% | 4/4 | −8.90% |
| **C1024** | `E/A` | 1.1076× (+10.76%) | 4/4 | +13.71% | 0/4 | +9.50% |
| **C2048** | `C/B` | **1.0907× (+9.07%)** | 4/4 | +4.05% | 0/4 | −1.04% |
| **C2048** | `D/B` | **1.0890× (+8.90%)** | 4/4 | +2.85% | 0/4 | +0.72% |
| **C2048** | `E/B` | 1.0392× (+3.92%) | 4/4 | +17.84% | 0/4 | +22.30% |
| **C2048** | `C/A` | **1.2359× (+23.59%)** | 4/4 | +19.86% | 0/4 | +21.21% |
| **C2048** | `D/A` | **1.2340× (+23.40%)** | 4/4 | +18.48% | 0/4 | +23.36% |
| **C2048** | `E/A` | 1.1776× (+17.76%) | 4/4 | +35.75% | 0/4 | +49.78% |

## Diagnostic `perf` Attribution (`B` vs `C`, C1024)

Structured self-sample data is archived in [perf_self.json](perf_self.json) (0 lost samples in both captures). Diagnostic throughput (excluded from Release scores): `perf_c1024_B = 340,087.1 TPS` (`P99 = 7.149 ms`), `perf_c1024_C = 361,747.3 TPS` (`P99 = 4.994 ms`).

In the uninstrumented Release `/proc` snapshots, dual `wal-io-worker` utilization stays between **153.97%–172.93%** total (~77%–86% each), while `tokio-rt-worker` rises from **828%–851%** (B) to **946%–965%** (C). In the separate diagnostic `perf` captures (`cpu-clock:u`), `tokio-rt-worker` accounts for **86.83%** (B) and **87.11%** (C) of sampled user-space CPU, and `wal-io-worker` accounts for **13.19%** (B) and **12.55%** (C).

| Symbol (`tokio-rt-worker` sampled user-space self%) | B (unbounded) | C (`P=4`) | Δ |
|---|---:|---:|---:|
| `blake3` | 7.49% | 5.67% | −1.82 pp |
| `crossbeam_skiplist::base::SkipList` (all methods) | 6.39% | 5.47% | −0.92 pp |
| `parking_lot::raw_mutex::RawMutex::lock_slow` | 5.12% | 5.63% | +0.51 pp |
| `parking_lot::raw_mutex::RawMutex::unlock_slow` | 0.75% | 0.73% | −0.02 pp |
| `InlineOrDetach` (excluding `drop_glue`) | 5.23% | 5.88% | +0.65 pp |
| `LsmMvccInner::publish_commit_ts_async` | 1.37% | 1.95% | +0.58 pp |
| `tokio::sync::notify::NotifiedProject::poll_notified` | 2.94% | 2.70% | −0.24 pp |
| `WalV7ResourceLedger` (`reserve_batch_charge` + `reserve_with_priority`) | 1.49% | 1.47% | −0.02 pp |
| `std::sys::sync::mutex::futex::Mutex::lock_contended` | 1.21% | 1.20% | −0.01 pp |

> **Caveat:** `perf_self.json` records self samples only (no caller stacks), so it does not identify which specific mutex instance accounts for `RawMutex::lock_slow` (`5.63%`) or `futex::Mutex::lock_contended` (`1.20%`). Treat specific lock targets as hypotheses until verified with caller-stack or mutex-diagnostic sampling.

## Next Steps

1. Collect a targeted caller-stack / mutex-diagnostic profile on `C (L=2, P=4)` to identify the exact lock instance(s) behind `RawMutex::lock_slow` (`5.63%`) and `futex::Mutex::lock_contended` (`1.20%`).
2. Keep `P=4` (default) on multi-lane V8; optionally evaluate `P=6` once the next shared-lock hotspot is addressed, and match `.seal` state when quantifying true `L=1` vs `L=2` scaling.

## Reproduction, Verification, and Cleanup

- **Artifacts:** [plan.json](plan.json), [run_m15_prep_ab_z3.py](run_m15_prep_ab_z3.py), [builds.json](builds.json), [host-metadata.json](host-metadata.json), [runs.csv](runs.csv), [perf_self.json](perf_self.json), [summary.json](summary.json), [remote-exit.json](remote-exit.json).
- **Host & storage:** GCP `z3-highmem-16-highlssd` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, CPUs 0–15), kernel `7.0.0-1022-gcp`, `rustc 1.101.0`, single Local SSD `/dev/nvme1n1` (`ext4 rw,noatime`).
- **Verification:** `summary.json` reports `complete: true` (`62/62`), `remote-exit.json` reports `failed: false` (`runs_started: 62`, `runs_completed: 62`), and every planned run passed `rc == 0`, `binary_sha256`, `v8_data_backend == "worker"`, `v8_header_flags`, `v8_max_inflight_tickets`, `v8_native_prep_permits`, and `wal_file_count > 0` (`A=4`, `B/C/D/E=3`). Both diagnostic Perf captures reported `perf_ok: true`. Raw archive and checksum remain off-repo under `bench-results/m15-prep-ab-z3-20261228/` (`m15-prep-ab.tgz: OK`, SHA-256 `7fe001e04c897b1c66dcd37808723e207c3abcca602048309932d3a8ae50788f`).
- **Cloud lifecycle & teardown:** VM apply started `2026-12-28T14:55:14Z`, destroy finished `2026-12-28T15:11:52Z` (16 min 38 s, 60-minute lifetime and $2 estimated-spend guard). Terraform destroyed all 5 resources; explicit `gcloud` inventory checks confirmed absence of instances, disks, firewall rules, networks, subnets, and routes. Actual GCP billing was not measured.
