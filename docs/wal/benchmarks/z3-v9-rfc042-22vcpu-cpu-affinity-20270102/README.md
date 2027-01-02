# RFC 042 Z3 22-vCPU 3-SSD V9 CPU Affinity Experiment (Arms A–F, `4L2W`, `C=3`)

This controlled 36-run experiment tests whether pinning and separating Tokio runtime threads, WAL I/O workers, and background/archive threads on `z3-highmem-22-highlssd` (22 SMT vCPUs across 11 physical cores, 3 independent NVMe Local SSDs, `4L2W`, `P=4`, `C=1024`, `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=3`, H4 off) eliminates the `T=10 -> T=16 -> T=20` throughput drop and Tokio CPU/op ramp found in Experiment A.

It also re-runs `WalCpuAttributionObservation` with adaptive sampling (`--wal-cpu-attribution-sample-every 256` for 2 s hotpath, `4096` for 45 s full), achieving **100.0% retention (`dropped=0`) across all 12 diagnostic runs**. **No engine code or production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count=1`) are changed.**

## Executive Summary

1. **Pinning cut CPU migrations by `−66.4%` to `−88.8%` across all 6 arm pairs (`−77.8%` to `−88.8%` in `bench_full_45s`) and reduced CPU/op in all 6/6 arm pairs (`−7.3%` to `−13.9%` total; `−2.89` to `−5.11 µs/op` Tokio)** — note that this is the **observed CPU/op reduction under the tested pinning layout**, not an isolated measurement of migration cost alone, because pinning simultaneously changes migration, SMT co-scheduling, slot sharing, and cache locality.
2. **Yet hard 1:1 pinning is *not* a net win on the full pipeline**; in `rel_full_45s`, Tokio `nonvol_cs/op` jumped sharply in `B_T10_sep` (`15.7×`) and `D_T16_sep` (`2.4×`), while staying essentially flat in `F_T20_pin` (`0.345 -> 0.343`, `1.0×`) despite its `−16.09%` TPS drop, alongside elevated `reservation_owner_*` / `resource_ledger_admission` waits (both **lock-holder preemption** and **slot-collision contention** from over-subscribed Tokio blocking and transient WAL worker threads remain hypotheses rather than established causes, since direct lock-hold-interval to scheduler-switch correlation was not captured and peak thread counts alone do not establish causal throughput impact):
   - **`rel_hotpath_2s`**: `F_T20_pin` vs `E_T20_def` jumped **`+17.38%`** (`320,683 -> 376,413 TPS`), `D_T16_sep` vs `C_T16_def` was flat (`+0.39%`), and `B_T10_sep` vs `A_T10_def` dropped **`−5.36%`** (`418,162 -> 395,755 TPS`).
   - **`rel_full_45s`**: `B_T10_sep` dropped **`−14.58%`** (`334,324 -> 285,569 TPS`, P99 `7.08 -> 11.80 ms`, `+66.7%`) and `F_T20_pin` dropped **`−16.09%`** (`299,089 -> 250,979 TPS`, P99 `8.18 -> 12.17 ms`, `+48.8%`), while `D_T16_sep` (which isolated `bg` on two dedicated cores `9..10`) held flat (`−0.65%`, CPU `−9.98%`).
3. **Full-window (`100.0%` retained, `drop=0`) producer attribution settles Experiment A's early-window estimate**:
   - **`bench_hotpath_2s` (`A_T10_def -> E_T20_def`)**: Tokio CPU/op `+15.74 µs/op` (`22.12 -> 37.86`); `producer_total_cpu_ns` `+1.88 µs/op` (`11.9%`); **outside producer scope `+13.86 µs/op` (`88.1%`)**.
   - **`bench_full_45s` (`A_T10_def -> E_T20_def`)**: Tokio CPU/op `+12.81 µs/op` (`28.75 -> 41.56`); `producer_total_cpu_ns` `−0.01 µs/op` (`0.0%`); **outside producer scope `+12.82 µs/op` (`100.0%`)**.
4. **Mutex ranking is unambiguous**:
   - `mvcc_sequencer` stayed flat across **all 6 arms** (`140–175 ns/op` wait).
   - Under `B_T10_sep` (`bench_full_45s`), `reservation_owner_admission` jumped **`520 -> 1,766 ns/op` (`3.40x`)**, `reservation_owner_retire` **`25 -> 165 ns/op` (`6.60x`)**, `resource_ledger_admission` **`357 -> 613 ns/op` (`+71.7%`)**, and `v8_ticket_resources_producer` **`146 -> 317 ns/op` (`+117%`)**.

**Decision / next step**: Keep **`T=10` default OS scheduling (`A_T10_def`: `418,162` hotpath / `334,324` full_45s TPS)** as the baseline. Do not adopt hard 1:1 CPU pinning in production. Prioritize reducing **`ReservationOwner` / `ResourceLedger` admission lock contention & hold time** plus **Tokio wakeup/scheduling overhead outside `WalCpuAttributionObservation`** before considering TPC or sharding.

## Topology & Arm Matrix

Discovered Z3-22 physical core pairs (`host-metadata.json`): `[[0,11], [1,12], [2,13], [3,14], [4,15], [5,16], [6,17], [7,18], [8,19], [9,20], [10,21]]`.

| Arm | `T` | Mode | WAL Workers (2) | Tokio Workers (`T`) | `v9_archive` / `bg_lsm` / `other` | Verified Mismatches |
| --- | ---: | --- | --- | --- | --- | ---: |
| `A_T10_def` | 10 | `default` | OS default (0–21) | OS default (0–21) | OS default (0–21) | n/a |
| `B_T10_sep` | 10 | `separated` | `0`, `11` (core 0) | `1..10` (10 primary siblings) | `12..21` (10 secondary siblings) | **0** |
| `C_T16_def` | 16 | `default` | OS default (0–21) | OS default (0–21) | OS default (0–21) | n/a |
| `D_T16_sep` | 16 | `separated` | `0`, `11` (core 0) | `1,12,2,13,...,8,19` (cores 1–8) | `9,10,20,21` (dedicated cores 9–10) | **0** |
| `E_T20_def` | 20 | `default` | OS default (0–21) | OS default (0–21) | OS default (0–21) | n/a |
| `F_T20_pin` | 20 | `pinned_nomig` | `0`, `11` (core 0) | `1,12,2,13,...,10,21` (cores 1–10) | `8,9,10,19,20,21` (cores 8–10) | **0** |

> **Important P1 disclosure — slot collisions (not strict 1:1 CPU exclusivity)**:
> Observed peak thread counts in `runs.csv` **exceeded** the configured slot counts in every pinned arm:
>
> | Phase | Arm | Tokio Slots | Observed Tokio Peak | WAL Slots | Observed WAL Peak |
> | --- | --- | ---: | ---: | ---: | ---: |
> | `rel_hotpath_2s` | `B_T10_sep` | 10 | 12 | 2 | 2 |
> | `rel_hotpath_2s` | `D_T16_sep` | 16 | 18 | 2 | 2 |
> | `rel_hotpath_2s` | `F_T20_pin` | 20 | 22 | 2 | 2 |
> | `rel_full_45s` (R1/R2) | `B_T10_sep` | 10 | 15 | 2 | 8 / 8 |
> | `rel_full_45s` (R1/R2) | `D_T16_sep` | 16 | 21 | 2 | 6 / 8 |
> | `rel_full_45s` (R1/R2) | `F_T20_pin` | 20 | 25 | 2 | 6 / 6 |
> | `bench_full_45s` | `B_T10_sep` | 10 | 15 | 2 | 6 |
> | `bench_full_45s` | `D_T16_sep` | 16 | 21 | 2 | 6 |
> | `bench_full_45s` | `F_T20_pin` | 20 | 25 | 2 | 6 |
>
> Two factors caused this overflow:
> 1. **Tokio runtime workers and Tokio blocking-pool threads share the same `tokio-rt-worker*` `/proc/<tid>/comm` prefix** (`+2` threads in 2 s hotpath, `+5` in 45 s full).
> 2. **During V9 rotation in `full_45s`**, retiring and successor `wal-io-worker` threads coexist transiently (`6–8` observed vs `2` slots).
>
> In the original run's `AffinityEnforcer._assign_slots()`, overflow threads fell back to `tid_map[tid] = tid % len(slots)`, pinning multiple active threads onto the **same** single-vCPU slot. Therefore, **`affinity_mismatches = 0` proves only that each thread's actual CPU mask matched its assigned slot — *not* strict 1:1 CPU exclusivity**. Those slot collisions are a plausible contributing hypothesis for the elevated `nonvol_cs/op` (at `T=10`/`T=16`) and `full_45s` regressions under pinning, though peak thread counts alone establish slot sharing rather than its causal share of the throughput loss.

> **Why `D_T16_sep` behaved differently from `B_T10_sep` and `F_T20_pin`**: Only `D_T16_sep` gave `v9_archive` / `bg_lsm` / `other` completely disjoint physical cores (`9..10`) from both WAL workers (`0`) and Tokio threads (`1..8`). In `B_T10_sep`, background/other threads shared physical cores `1..10` via SMT secondary siblings; in `F_T20_pin`, they shared cores `8..10` with 6 Tokio threads. Combined with the slot collisions above, preventing OS migration under contention correlates with elevated `nonvol_cs/op` and convoy waits (lock-holder preemption remains a **high-confidence hypothesis**, since lock-hold intervals were not correlated directly with scheduler-switch timestamps).

> **Post-experiment runner updates**: After the archived `.tgz` was produced, `run_z3_v9_cpu_affinity.py` was updated to track slot-overflow events (`affinity_tokio_slot_overflows`, `affinity_worker_slot_overflows`), least-loaded overflow assignment, `affinity_max_threads_per_cpu` (`peak_cpu_occupancy`), atomic CSV checkpoints (committing telemetry before run rows and checking telemetry presence on resume), and resume provenance validation against saved `host-metadata.json` and `builds.json`. All historical `.tgz` / `.csv` / `.json` results remain unaltered.

## Environment & Provenance

| Item | Value |
| --- | --- |
| Machine / zone | `z3-highmem-22-highlssd` / `us-east1-b` (22 vCPUs, 11 physical cores, 3 independent NVMe SSDs) |
| CPU / kernel | `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz` / `7.0.0-1022-gcp` |
| Rust compiler | `rustc 1.102.0-nightly (75a3786af 2026-11-30)` |
| Base commit | `971c0f3df4195cbf8000ec45ec91a69c6a01c2ac` |
| `release` patch | `v9-22vcpu-cli.patch` (`a89a83c23660b9b79b54010be6709e64e88a6fafc174b3b89294a7b8a503fbb9`, touches `write-perf.rs` and `lsm_storage.rs` for V9 backlog sampling and archive-worker init, matching Exp A/B) |
| `bench` patch | `v9-22vcpu-cli-expa-bench.patch` (`6ddd95c98b8faee8a74aaa173e2fda31bef6b2af9fa82e8e26b10bc4e129f515`, extends `write-perf.rs` CLI V9 validation checks only) |
| Upfront 3-SSD `fio` gate | **PASS** (`ssd0=1373.70 MiB/s / 14.51 µs`, `ssd1=1476.58 MiB/s / 12.86 µs`, `ssd2=1348.45 MiB/s / 14.48 µs`, `bw_diff=8.68%`) |
| Archive tarball SHA-256 | `c19616bfcc3c17c9c09ba46bba3ceb0d29920215fad9577c2c649b572a5fac6d` (`z3-v9-cpu-affinity.tgz`, `complete: true`, `failed: false`, 36/36 ok) |

> **Virtualized PMU caveat**: Hardware PMU counters (`cycles`, `instructions`, `cache-misses`, `LLC-*`) are not exposed on Z3 Sapphire Rapids VMs. `perf stat` captured `task-clock,cpu-clock,context-switches,cpu-migrations,page-faults` asynchronously over sub-windows: `1.2 s` inside `bench_hotpath_2s` (starting at `0.3 s`) and `20 s` inside `bench_full_45s` (starting at `10 s`).

## Unprofiled Release Controls (`rel_hotpath_2s`, `rel_full_45s`)

| Phase | Arm | Runs | TPS | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | Proc CPU (µs/op) | Tokio (µs/op) | Worker (µs/op) | Archive (µs/op) | Util (%) | WA |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | `A_T10_def` | 2 | **418,162** | 2.35 | 4.33 | 5.99 | 7.51 | 25.47 | 20.32 | 4.31 | 0.00 | 48.4 | 3.76 |
| `rel_hotpath_2s` | `B_T10_sep` | 2 | 395,755 | 2.47 | 4.60 | 5.43 | 6.54 | **22.42** | **17.26** | 4.40 | 0.00 | 40.3 | 3.59 |
| `rel_hotpath_2s` | `C_T16_def` | 2 | 399,613 | 2.38 | 5.34 | 7.02 | 8.73 | 34.99 | 29.35 | 4.59 | 0.00 | 63.5 | 3.86 |
| `rel_hotpath_2s` | `D_T16_sep` | 2 | 401,172 | 2.44 | 4.88 | 6.76 | 9.24 | 31.71 | 26.46 | 4.46 | 0.00 | 57.8 | 3.64 |
| `rel_hotpath_2s` | `E_T20_def` | 2 | 320,683 | 2.94 | 7.24 | 8.70 | 10.96 | 44.22 | 37.38 | 5.43 | 0.00 | 64.2 | 4.19 |
| `rel_hotpath_2s` | `F_T20_pin` | 2 | 376,413 | 2.48 | 6.84 | 9.16 | 11.61 | 38.09 | 32.27 | 4.74 | 0.00 | 65.1 | 3.82 |
| `rel_full_45s` | `A_T10_def` | 2 | **334,324** | 2.72 | **7.08** | 47.23 | 155.78 | 38.51 | 26.88 | 4.82 | 5.01 | 58.6 | 6.77 |
| `rel_full_45s` | `B_T10_sep` | 2 | 285,569 | 2.98 | 11.80 | 55.30 | 148.85 | **35.68** | **23.64** | 5.02 | 5.36 | 46.5 | 6.77 |
| `rel_full_45s` | `C_T16_def` | 2 | 302,286 | 2.94 | 8.18 | 32.75 | 91.66 | 49.02 | 36.24 | 5.28 | 5.48 | 67.4 | 6.77 |
| `rel_full_45s` | `D_T16_sep` | 2 | 300,315 | 2.88 | 9.26 | 26.69 | 104.52 | 44.13 | 31.97 | 5.04 | 5.39 | 60.3 | 6.59 |
| `rel_full_45s` | `E_T20_def` | 2 | 299,089 | 3.06 | 8.18 | 35.48 | 106.98 | 50.68 | 37.87 | 5.26 | 5.53 | 68.9 | 6.74 |
| `rel_full_45s` | `F_T20_pin` | 2 | 250,979 | 3.42 | 12.17 | 25.78 | 75.68 | 47.00 | 33.95 | 5.39 | 5.66 | 53.5 | 6.98 |

### Pairwise Affinity Deltas (Pinned/Separated vs Default)

| Phase | Comparison | TPS Δ | P99 Δ | Proc CPU/op Δ | Tokio CPU/op Δ | Worker CPU/op Δ |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `rel_hotpath_2s` | `B_T10_sep` vs `A_T10_def` | −5.36% (−22,407) | +6.33% | −11.98% (−3.05 µs/op) | −3.06 µs/op | +0.09 µs/op |
| `rel_hotpath_2s` | `D_T16_sep` vs `C_T16_def` | +0.39% (+1,558) | −8.58% | −9.39% (−3.29 µs/op) | −2.89 µs/op | −0.12 µs/op |
| `rel_hotpath_2s` | `F_T20_pin` vs `E_T20_def` | **+17.38% (+55,730)** | −5.53% | −13.87% (−6.14 µs/op) | −5.11 µs/op | −0.69 µs/op |
| `rel_full_45s` | `B_T10_sep` vs `A_T10_def` | **−14.58% (−48,755)** | **+66.70%** | −7.34% (−2.83 µs/op) | −3.24 µs/op | +0.20 µs/op |
| `rel_full_45s` | `D_T16_sep` vs `C_T16_def` | −0.65% (−1,971) | +13.11% | −9.98% (−4.89 µs/op) | −4.27 µs/op | −0.24 µs/op |
| `rel_full_45s` | `F_T20_pin` vs `E_T20_def` | **−16.09% (−48,109)** | **+48.79%** | −7.26% (−3.68 µs/op) | −3.91 µs/op | +0.12 µs/op |

### Diagnostic Perturbation (`bench_*` vs `rel_*`)

- `bench_full_45s` vs `rel_full_45s`: TPS `−2.98%` to `−8.13%`, Proc CPU/op `+4.75%` to `+13.39%` (highest on `F_T20_pin`).
- `bench_hotpath_2s` vs `rel_hotpath_2s`: TPS `−10.36%` to `+3.22%`, Proc CPU/op `+1.54%` to `+13.56%`.
- Diagnostic runs are separated from unprofiled Release controls and must not be reported as unprofiled throughput scores.

## Context Switches & CPU Migrations

| Arm | `rel_hotpath_2s` Tokio `vol` / `nonvol` cs/op | `rel_full_45s` Tokio `vol` / `nonvol` cs/op | `bench_hotpath_2s` `perf stat` `cs/op` / `mig/op` | `bench_full_45s` `perf stat` `cs/op` / `mig/op` |
| --- | --- | --- | --- | --- |
| `A_T10_def` | 0.366 / **0.003** | 0.416 / **0.011** | 0.465 / 0.00250 | 0.670 / 0.00767 |
| `B_T10_sep` | 0.321 / **0.167** (55.7×) | 0.373 / **0.173** (15.7×) | 0.618 / **0.00084** (−66.4%) | 0.895 / **0.00170** (−77.8%) |
| `C_T16_def` | 0.852 / 0.031 | 0.910 / 0.123 | 0.906 / 0.02240 | 1.168 / 0.08108 |
| `D_T16_sep` | 0.680 / 0.220 (7.1×) | 0.736 / 0.290 (2.4×) | 0.987 / **0.00443** (−80.2%) | 1.241 / **0.00910** (−88.8%) |
| `E_T20_def` | 1.482 / 0.202 | 1.015 / 0.345 | 1.519 / 0.14875 | 1.484 / 0.18163 |
| `F_T20_pin` | 1.187 / 0.282 (1.4×) | 0.902 / 0.343 (1.0×) | 1.522 / **0.01935** (−87.0%) | 1.358 / **0.02390** (−86.8%) |

## Full-Window Producer CPU Attribution (`100.0%` Retained, `dropped=0`)

Every diagnostic run retained 100.0% of selected producer samples (`wal_cpu_attr_sample_every=256` for 2 s, `4096` for 45 s; `2,531–3,552` kept, `0` dropped).

| Phase | Arm | Tokio (µs/op) | Producer (µs/op) | Outside Scope (µs/op) | Outside % | `seq_wait` (ns) | `seq_hold` (ns) | `admit` (ns) | `frame_finish` (ns) | Avg Tickets/Group | Kept / Drop |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `bench_hotpath_2s` | `A_T10_def` | 22.12 | 21.10 | 1.03 | 4.6% | 496.8 | 3,577.8 | 5,058.0 | 4,877.6 | 16.48 | 3,032 / 0 |
| `bench_hotpath_2s` | `B_T10_sep` | 19.53 | 18.74 | 0.79 | 4.1% | 455.4 | 3,224.1 | 4,406.8 | 4,414.2 | 16.82 | 2,776 / 0 |
| `bench_hotpath_2s` | `C_T16_def` | 30.93 | 22.57 | 8.37 | 27.1% | 553.1 | 3,813.1 | 5,508.2 | 5,073.3 | 15.93 | 2,986 / 0 |
| `bench_hotpath_2s` | `D_T16_sep` | 29.66 | 22.21 | 7.45 | 25.1% | 520.7 | 3,853.3 | 5,430.3 | 5,086.1 | 15.56 | 2,818 / 0 |
| `bench_hotpath_2s` | `E_T20_def` | 37.86 | 22.98 | **14.88** | **39.3%** | 559.4 | 3,934.8 | 5,751.4 | 5,186.0 | 13.97 | 2,592 / 0 |
| `bench_hotpath_2s` | `F_T20_pin` | 35.56 | 22.00 | 13.56 | 38.1% | 517.0 | 3,852.7 | 5,446.8 | 5,036.2 | 14.74 | 2,748 / 0 |
| `bench_full_45s` | `A_T10_def` | 28.75 | 24.03 | 4.72 | 16.4% | 544.7 | 3,724.8 | 5,966.3 | 6,056.2 | 16.42 | 3,552 / 0 |
| `bench_full_45s` | `B_T10_sep` | 24.27 | 20.86 | 3.41 | 14.1% | 494.2 | 3,376.9 | 5,317.3 | 5,511.3 | 13.39 | 2,885 / 0 |
| `bench_full_45s` | `C_T16_def` | 38.16 | 24.41 | 13.75 | 36.0% | 561.4 | 3,908.6 | 6,130.1 | 6,065.0 | 15.71 | 3,223 / 0 |
| `bench_full_45s` | `D_T16_sep` | 34.40 | 23.06 | 11.35 | 33.0% | 534.2 | 3,742.1 | 5,886.2 | 5,804.6 | 15.88 | 3,171 / 0 |
| `bench_full_45s` | `E_T20_def` | 41.56 | 24.02 | **17.54** | **42.2%** | 555.3 | 3,923.5 | 6,106.2 | 6,025.1 | 14.81 | 3,101 / 0 |
| `bench_full_45s` | `F_T20_pin` | 39.63 | 23.01 | 16.63 | 42.0% | 556.1 | 3,807.0 | 5,839.9 | 5,600.9 | 14.04 | 2,531 / 0 |

## Mutex Lock Contention (`mutex_lock_summary.csv`, `bench_full_45s` wait ns/op & contended %)

| Lock | `A_T10_def` | `B_T10_sep` | `C_T16_def` | `D_T16_sep` | `E_T20_def` | `F_T20_pin` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `reservation_owner_admission` | 520 (7.8%) | **1,766 (8.4%)** | 608 (6.9%) | **1,030 (7.6%)** | 815 (6.6%) | **960 (6.3%)** |
| `resource_ledger_admission` | 357 (9.4%) | **613 (7.3%)** | 439 (10.0%) | **544 (9.0%)** | 459 (8.9%) | **568 (9.1%)** |
| `v8_ticket_resources_producer` | 146 (3.5%) | **317 (3.5%)** | 163 (2.7%) | 219 (2.9%) | 201 (2.6%) | 216 (2.5%) |
| `v8_coordinator_state_admission` | 266 (6.7%) | 389 (5.7%) | 277 (5.7%) | 287 (5.5%) | 267 (5.2%) | 284 (4.9%) |
| `mvcc_sequencer` | 144 (4.8%) | 140 (3.3%) | 162 (5.6%) | 158 (4.5%) | 171 (5.3%) | 158 (5.3%) |
| `reservation_owner_retire` | 25 (6.4%) | **165 (6.6%)** | 45 (6.3%) | 68 (6.8%) | 78 (5.8%) | **115 (5.4%)** |
| `resource_ledger_retire` | 18 (9.9%) | 23 (8.4%) | 22 (10.1%) | 22 (9.3%) | 23 (8.7%) | 22 (8.4%) |
| `v8_frontier_allocator_admission` | 102 (0.6%) | 88 (0.6%) | 101 (0.5%) | 107 (0.5%) | 94 (0.5%) | 102 (0.5%) |

## Archived Artifacts

- Summary & metadata: `summary.json`, `remote-exit.json`, `host-metadata.json`, `fio_summary.json`, `builds.json`, `plan.json`
- Tabular data: `runs.csv`, `thread_telemetry.csv`, `mutex_lock_summary.csv`, `wal_pipeline_summary.csv`, `perf_stat_summary.csv`
- `perf stat` captures: `perf_stat_bench_{hotpath_2s,full_45s}_r1_*.txt` (12 files)
- Reproducibility & raw archive: `run_z3_v9_cpu_affinity.py`, `split_ssds_3.sh`, `v9-22vcpu-cli.patch`, `v9-22vcpu-cli-expa-bench.patch`, `z3-v9-cpu-affinity.tgz`, `z3-v9-cpu-affinity.tgz.sha256`
