# RFC 041 Z3 Paired A/B Report: PR #948 Global `write_lock` Trim (`T=10/12`, 2026-12-29)

Same-host paired 20-run single-NVMe experiment comparing `main` before PR #948
(`A`: `930c4132abb943288c93c9cf5b635217398e0fa8`) against PR #948
(`B`: `a0c60896f8ce1ec9e0881a1b6be96f02771231ae`, global `mvcc.write_lock` trim),
holding `L=2`, `W_total=1024` (`512/lane`), `P=4`, and `C=1024` fixed across
`T=10` and `T=12`.

- **Matrix**: 20 runs total, zero source patches (`source_patch_sha256: null`):
  - `release`: `T=10` and `T=12` × 4 counterbalanced rounds (`AB`, `BA`, `AB`,
    `BA`) = **16 runs** (`--no-default-features`, `--measurement-secs 2`)
  - `diag`: `T=10` (`AB`) and `T=12` (`BA`) = **4 runs** (`--features bench`,
    `--profile`, `--mutex-lock-sample-every 64`,
    `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`, `--measurement-secs 2`)
- **Archive**: verified off-repo (`pr948-ab-z3.tgz`, 58 KiB, SHA-256
  `4ae7e49e15ea4ab0afc9b1ddd727225852e36135ed051b5bfcae54b1621e5325`),
  `summary.json` `complete: true` (`20/20`), `remote-exit.json` `failed: false`,
  all 20 `{result.json, run-metadata.json}` pairs verified with `rc = 0`, zero
  incomplete CPU samples (`cpu_sample_incomplete: false` on all 20 runs),
  exact `wal_io_worker_count == 2` and `tokio_active_worker_count == T` on all
  20 runs, and valid `wal_pipeline` + `mutex_lock_diagnostics` on all 4 `diag`
  runs.

## Executive Summary

**PR #948 cut outer `mvcc_sequencer` hold time by `−278 to −326 ns/op`
(`−19.3%` to `−23.8%`), reduced contention by `−7.6 to −7.9 pp`, and lifted
`diag` TPS by `+3.61%` at both `T=10` and `T=12` — while uninstrumented
`release` TPS and P99 stayed flat (`−0.63%` at `T=10`, `+0.19%` at `T=12`,
`2/4` wins each).**

1. **In `diag` (where `mvcc_sequencer` is heavily occupied under 1-in-64
   sampling), the lock trim delivered the exact expected reduction:**
   - **`T=10` (`diag`, `n=1`)**:
     - `mvcc_sequencer` hold: **`2.277 → 1.936 µs/op` (`−0.341 µs/op`, `−14.98%`)**
     - Nested `v8_coordinator_state_admission` hold: `0.910 → 0.895 µs/op` (`−0.015 µs/op`)
     - Outer (`mvcc_sequencer - coord`): **`1.367 → 1.041 µs/op` (`−0.326 µs/op`, `−23.85%`)**
     - `mvcc_sequencer` contended: **`32.20% → 24.56%` (`−7.64 pp`)**; est. wait:
       `837.7 → 745.1 ms` (`−11.05%`); est. hold: `1,683.7 → 1,483.2 ms`
       (`84.2% → 74.2%` of the 2 s window); `hold_p99`: `16,384 → 8,192 ns`.
     - `diag` TPS: **`369,740.6 → 383,077.4` (`+3.61%`)**; CPU/op:
       `29.002 → 28.039 µs/op` (`−3.32%`).
   - **`T=12` (`diag`, `n=1`)**:
     - `mvcc_sequencer` hold: **`2.390 → 2.120 µs/op` (`−0.270 µs/op`, `−11.30%`)**
     - Nested `v8_coordinator_state_admission` hold: `0.947 → 0.955 µs/op` (`+0.008 µs/op`)
     - Outer (`mvcc_sequencer - coord`): **`1.443 → 1.165 µs/op` (`−0.278 µs/op`, `−19.27%`)**
     - `mvcc_sequencer` contended: **`31.86% → 23.99%` (`−7.87 pp`)**; est. wait:
       `858.8 → 686.4 ms` (`−20.07%`); est. hold: `1,655.6 → 1,521.4 ms`
       (`82.8% → 76.1%` of the 2 s window).
     - `diag` TPS: **`346,243.2 → 358,730.5` (`+3.61%`)**; P99:
       `4.130 → 3.969 ms` (`−3.90%`).
2. **In uninstrumented `release` (`n=4` counterbalanced pairs per `T`), TPS,
   P99, CPU/op, and `ivctx` stayed within run-to-run variance:**
   - **`T=10`**: TPS `409,257.5 → 406,668.3` (`−0.63%`, `2/4` wins), P99
     `3.962 → 3.992 ms` (`+0.76%`, `2/4` wins), CPU/op `25.499 → 25.713 µs/op`
     (`+0.84%`), `ivctx` `39,455 → 39,211` (`−0.62%`).
   - **`T=12`**: TPS `390,734.3 → 391,459.0` (`+0.19%`, `2/4` wins), P99
     `3.912 → 4.000 ms` (`+2.25%`, `1/4` wins), CPU/op `28.921 → 29.098 µs/op`
     (`+0.61%`), `ivctx` `94,112 → 94,478` (`+0.39%`).
3. **Interpretation & decision:**
   - **Keep PR #948**: it cleanly removes `~0.28–0.33 µs/op` from the outer
     global `write_lock` critical section with no clear performance regression
     observed and lowers `mvcc_sequencer` contention when the lock is tight
     (`diag`). Directionally, in `release`, `CPU/op` rose in `6/8` pairs (`3/4`
     at `T=10`, `+0.84%`; `3/4` at `T=12`, `+0.61%`), `T=12` P99 rose in `3/4`
     pairs (`+2.25%`, `1/4` wins), and `T=12` P99.9 mean rose `+4.67%`
     (`5.327 → 5.576 ms`); with `n=4` pairs per cell, these small shifts neither
     confirm a regression nor prove zero regression.
   - **Why `release` did not lift**: global `write_lock` hold time is not yet
     proven to be the primary `release` throughput bottleneck, and `diag`
     sampling/timing overhead likely amplifies the observed `+3.61%` `diag` TPS
     lift. Trimming `~300 ns/op` off the outer global lock neither breaks the
     `~407–409k TPS` (`T=10`) ceiling nor closes the `T=12` gap (`~391k TPS`,
     `ivctx ~94k` vs `~39k` at `T=10`). Multiple factors remain active in
     `release` — including shared cache-line traffic in `LsmMvccInner`,
     cross-lane serialization on `write_lock` +
     `v8_coordinator_state_admission`, host scheduling/oversubscription at
     `T=12`, and NVMe utilization (`92.3–92.5%` at `T=10`).
   - **Next step**: proceed strictly single-variable to **PR 2 (`CachePadded`
     hot-atomic isolation in `LsmMvccInner`)**, followed by **PR 3 (Per-Lane
     Admission)**, **PR 4 (Coordinator lock-free completion fast path)**, and
     **Experiment 5 (CPU affinity)**.

## 1. Release Paired A/B (`--no-default-features`, 4 Counterbalanced Rounds per `T`)

| Cell | Arm | Commit | TPS Mean | TPS Range | Δ TPS vs `A` (Wins) | P50 (ms) | P95 (ms) | P99 (ms) | Δ P99 vs `A` (Wins) | P99.9 (ms) | Max (ms) | CPU µs/op | Δ CPU | WAL % | Tokio % | `vctx` | `ivctx` | RSS (MiB) | Write MiB/s | IOPS | B/op | QD | Await (ms) | Util % |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `T=10` | `A` | `930c4132` | 409,257.5 | 401k–414k | - | 2.417 | 3.401 | 3.962 | - | 4.704 | 6.454 | 25.499 | - | 175.09% | 840.56% | 477,698 | 39,455 | 997.1 | 1,439.7 | 124,006.7 | 3,689 | 2.894 | 0.024 | 92.28% |
| `T=10` | `B` | `a0c60896` | 406,668.3 | 400k–414k | -0.63% (2/4) | 2.435 | 3.455 | 3.992 | +0.76% (2/4) | 4.705 | 6.224 | 25.713 | +0.84% | 174.10% | 844.33% | 470,690 | 39,211 | 990.4 | 1,430.0 | 122,464.9 | 3,687 | 2.764 | 0.023 | 92.47% |
| `T=12` | `A` | `930c4132` | 390,734.3 | 387k–395k | - | 2.565 | 3.303 | 3.912 | - | 5.327 | 6.953 | 28.921 | - | 172.32% | 930.23% | 591,460 | 94,112 | 953.1 | 1,351.5 | 109,854.3 | 3,627 | 2.477 | 0.022 | 89.55% |
| `T=12` | `B` | `a0c60896` | 391,459.0 | 388k–393k | +0.19% (2/4) | 2.549 | 3.357 | 4.000 | +2.25% (1/4) | 5.576 | 7.194 | 29.098 | +0.61% | 172.95% | 939.17% | 589,996 | 94,478 | 954.7 | 1,352.2 | 110,057.8 | 3,622 | 2.463 | 0.022 | 89.80% |

## 2. Diagnostic `--profile --mutex-lock-sample-every 64` (`--features bench`, `n=1`)

| Cell | Arm | TPS | Δ TPS | P99 (ms) | CPU µs/op | WAL % | Tokio % | `ivctx` | `ops/sync` | `fdatasync` (µs) | Event-Sampled Occ/L | Util % | `mvcc_sequencer` Hold (ms / µs/op) | `seq` Cont % | `seq` Wait (ms) | `seq` p50/p95/p99 (ns) | `coord` Hold (µs/op) | `coord` Cont % | `coord` Wait (ms) | Outer `seq - coord` (µs/op) | `frontier` (µs/op) | `ledger_adm` (µs/op) | `ledger_ret` (µs/op) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `T=10` | `A` | 369,740.6 | - | 3.813 | 29.002 | 183.02% | 862.20% | 29,118 | 19.00 | 30.67 | 50.04 | 93.07% | 1,683.68 / 2.277 | 32.199% | 837.723 | 2,048 / 4,096 / 16,384 | 0.910 | 10.759% | 174.060 | 1.367 | 0.182 | 0.277 | 0.225 |
| `T=10` | `B` | 383,077.4 | **+3.61%** | 3.955 | 28.039 | 184.40% | 865.33% | 35,504 | 20.09 | 31.46 | 54.18 | 92.39% | **1,483.23 / 1.936** | **24.556%** | **745.147** | 2,048 / 4,096 / **8,192** | 0.895 | 10.761% | 161.042 | **1.041** | 0.162 | 0.288 | 0.225 |
| `T=12` | `A` | 346,243.2 | - | 4.130 | 32.714 | 180.00% | 929.26% | 80,572 | 19.60 | 33.64 | 53.78 | 88.31% | 1,655.60 / 2.390 | 31.862% | 858.779 | 2,048 / 4,096 / 16,384 | 0.947 | 11.143% | 158.689 | 1.443 | 0.177 | 0.293 | 0.266 |
| `T=12` | `B` | 358,730.5 | **+3.61%** | 3.969 | 32.404 | 181.85% | 959.09% | 80,615 | 20.12 | 33.65 | 54.00 | 89.65% | **1,521.42 / 2.120** | **23.993%** | **686.395** | 2,048 / 4,096 / 16,384 | 0.955 | 10.631% | 157.912 | **1.165** | 0.175 | 0.307 | 0.253 |

*Lock nesting: `resource_ledger_admission` executes outside `mvcc_sequencer` (in `prepare_native_point()` before `write_lock`); `v8_frontier_allocator_admission` is nested inside `v8_coordinator_state_admission`; and `Outer seq - coord` is `mvcc_sequencer - v8_coordinator_state_admission` (which includes waiting on `v8_coordinator_state_admission`).*

## Host, Builds & Cleanup

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,672 KiB RAM) |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Single NVMe `/dev/nvme1n1` (`ext4 rw,noatime`, mdadm RAID0 stopped and reformatted prior to runs) |
| Arm `A` (base) | `930c4132abb943288c93c9cf5b635217398e0fa8` (`release` `sha256: 12969cdb68f5...`, `bench` `sha256: ac8f01268817...` — bit-identical to PR #944/#945/#947) |
| Arm `B` (PR #948) | `a0c60896f8ce1ec9e0881a1b6be96f02771231ae` (`release` `sha256: b74550ebfaec...`, `bench` `sha256: 6c3a6aaf190b...`) |
| Cloud lifecycle | Isolated VPC/subnet with `/32` SSH rule; destroyed cleanly via `terraform destroy` (`5 destroyed`) after local archive verification; all 6 `gcloud` resource checks returned clean/empty |

## Caveats

1. **`diag` uses `--features bench --profile --mutex-lock-sample-every 64`
   (`n=1` per cell)**, which lowers TPS relative to `release` and scales
   estimated wait/hold totals from 1-in-64 sampling (log2 upper-bound
   percentiles). Use `release` for throughput/P99 comparisons and `diag` for
   relative lock-hold/contention deltas.
2. **Tokio thread naming**: on Tokio 1.52, `tokio_worker_count == T + 2`
   (including 2 idle blocking-pool threads); the runner verifies
   `tokio_active_worker_count == T` and `wal_io_worker_count == 2` on all 20
   runs.
3. **`mvcc_publication` and `v8_data_submission`** reported `0` acquisitions on
   this multi-lane path.

## Files in This Directory

- `README.md` — this report.
- `runs.csv`, `sweep_summary.json`, `summary.json`, `host-metadata.json`,
  `builds.json`, `plan.json` — run data and provenance.
- `run_pr948_ab_z3.py` — verbatim 20-run paired A/B runner script.
