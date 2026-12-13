# RFC 037 M1b matched-throughput and kernel diagnostics on GCP, 2026-12-13

**At matched throughput (300, 450, and 600 MiB/s at QD=4), `RWF_DSYNC` (Arm C) reduced process CPU/GiB in all 15/15 matched pairs (-37.8% to -46.7% median) and lowered end-to-end P99 in 12/15 pairs (-41.2% to -98.6% median), while bypassing per-group `io-wq` enqueues (`0` vs `16,448`) and `ext4_sync_file_enter` calls (`1` setup sync vs `16,449`) in `trace-cmd` runs.**

> [!NOTE]
> **CPU accounting & matched-throughput boundaries:**
> - Across the 45 M1b runs, 43/45 still recorded `/proc/stat` `host_busy_seconds_per_gib < process_cpu_seconds_per_gib` (`host_stat_below_process: true`). `schedstat` measures task runqueue running time (not all system-wide IRQ/softirq costs), so Process CPU, Schedstat CPU, and `/proc/stat` Host Busy CPU are reported as separate views.
> - All 45/45 M1b runs executed cleanly, and **44/45** met the ±2% matched-throughput criterion. At 600 MiB/s round 0, `m1b-32-t600-r0-b` reached `587.53 MiB/s` (-2.08% vs target, +2.12% C/B throughput gap). Both the all-5-pair and valid-4-pair summaries are shown below.
> - No per-window backlog time series was recorded; at 450 and 600 MiB/s, global Queue P99 reached 8.2–44.2 ms, so sustained queue stability across the full run cannot be verified from global P99 alone.

## Environment, calibration, and qualification

All 72 runs ran on a disposable `us-central1-a` `c4-standard-16-lssd` host running Linux `7.0.0-1021-gcp` with two 375 GiB NVMe Local SSDs (`nvme0n1`, `nvme1n1`) on `/dev/md127` RAID0 (`ext4`, `rw,noatime,stripe=256`), using the same release binary (`durability-perf` with `bench` feature) built from commit `58ad9d0f1ca9d641de14fd95a411fa60f9bef57a`.

- **CPU & schedstat calibration**: `/proc/sys/kernel/sched_schedstats` was `0` by default on the host; enabling it (`1`) and running a 2.000 s busy-burn yielded `process_time = 1.998 s`, `/proc/stat = 2.05 s`, and `/proc/schedstat = 2.047 s`. Across all 45 M1b runs, `host_sched_cpu_seconds_per_gib` tracked `process_cpu_seconds_per_gib` within ~1% (`host_sched_cpu_status: "ok"`).
- **Qualification (9/9 passed, QD=4, 16 KiB × 1 GiB, immediate mode)**: `scheduled_durable_mib_per_sec` stayed within 0.004% of target across all three rates (`299.99–300.00`, `449.99–450.00`, `599.99–600.00 MiB/s`) with zero readback, token, or I/O errors.

## M1b matched-throughput performance (45 runs, QD=4, immediate mode)

Five rounds rotated arm order within each target rate (`[a,b,c]`, `[b,c,a]`, `[c,a,b]`, `[a,c,b]`, `[b,a,c]`). Values in the first table are five-round medians (`runs.csv` preserves all 45 runs).

| Target (MiB/s) | Arm | Sched MiB/s | Proc CPU (s/GiB) | Schedstat CPU (s/GiB) | Host Stat (s/GiB) | E2E P99 (µs) | Queue P99 / Max (µs) | Durable P99 (µs) | Dev QD | OOO Ratio |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 300 | A | 300.00 | 0.984 | 0.985 | 0.450 | 2,698.2 | 2,496.2 / 6,058.1 | 221.3 | 0.630 | 0.0239 |
| 300 | B | 300.00 | 2.466 | 2.484 | 1.490 | 3,552.6 | 3,345.8 / 6,670.9 | 185.6 | 0.625 | 0.0002 |
| 300 | C | 300.00 | 1.529 | 1.533 | 1.330 | 51.2 | 2.9 / 48.1 | 49.8 | 0.548 | 0.0000 |
| 450 | A | 450.00 | 4.735 | 4.736 | 4.680 | 23,989.3 | 23,852.5 / 28,310.3 | 243.1 | 1.016 | 0.0268 |
| 450 | B | 449.99 | 2.005 | 2.005 | 1.400 | 27,738.2 | 27,600.8 / 31,769.2 | 260.2 | 0.913 | 0.0014 |
| 450 | C | 450.00 | 1.239 | 1.244 | 0.940 | 14,784.8 | 14,647.3 / 16,831.1 | 179.1 | 0.906 | 0.0007 |
| 600 | A | 600.00 | 3.912 | 3.912 | 3.800 | 30,270.9 | 30,196.8 / 30,753.8 | 393.6 | 1.662 | 0.0785 |
| 600 | B | 599.98 | 1.582 | 1.583 | 1.180 | 44,268.3 | 44,165.4 / 46,519.5 | 291.3 | 1.138 | 0.0045 |
| 600 | C | 599.99 | 0.864 | 0.869 | 0.650 | 8,342.4 | 8,239.6 / 11,786.6 | 189.5 | 1.315 | 0.0054 |

### Paired C/B medians, spreads, and 600 MiB/s sensitivity

Paired changes are `100 × (C / B − 1)` within each matched round, showing median `[min, max]` and `lower/total` win count. At 600 MiB/s, the `4 valid` row excludes round 0 (`m1b-32-t600-r0-b` missed the ±2% target gate).

| Target (Pairs) | Proc CPU | Schedstat CPU | Durable P99 | Durable P99.9 | E2E P99 | E2E P99.9 |
| --- | --- | --- | --- | --- | --- | --- |
| 300 (5/5) | -37.84% [-39.44, -36.78] (5/5) | -37.45% [-38.71, -36.50] (5/5) | -72.32% [-77.47, +75.19] (4/5) | -77.90% [-88.90, +22.43] (4/5) | -98.56% [-99.61, +52.90] (4/5) | -98.28% [-99.67, +22.49] (4/5) |
| 450 (5/5) | -39.76% [-40.93, -35.90] (5/5) | -39.53% [-41.03, -35.56] (5/5) | -9.65% [-44.35, +1.76] (4/5) | -19.98% [-36.95, +42.61] (4/5) | -52.16% [-96.06, +4088.64] (4/5) | -46.79% [-94.17, +2657.77] (4/5) |
| 600 (all 5) | -46.68% [-48.97, -36.76] (5/5) | -46.60% [-48.95, -36.75] (5/5) | -12.99% [-83.67, +88.58] (3/5) | -6.75% [-86.36, +87.44] (4/5) | -41.16% [-99.83, +2555.50] (4/5) | -38.02% [-99.84, +1101.96] (4/5) |
| 600 (4 valid) | -43.94% [-48.97, -36.76] (4/4) | -43.89% [-48.95, -36.75] (4/4) | +13.85% [-83.67, +88.58] (2/4) | -4.58% [-86.36, +87.44] (3/4) | -37.21% [-99.83, +2555.50] (3/4) | -34.14% [-99.84, +1101.96] (3/4) |

Excluding round 0 at 600 MiB/s leaves the Process/Schedstat CPU (-43.94%) and E2E P99 (-37.21%) advantages intact, while Durable P99 flips from -12.99% to +13.85%. Tail-latency behavior is therefore less uniform across runs than the 15/15 Process CPU reduction.

## `cq-batch` sensitivity (6 runs, QD=4)

| Target (MiB/s) | Arm B Submit Syscalls | Arm C Submit Syscalls | B / C Proc CPU (s/GiB) | C/B Proc CPU | B / C Schedstat CPU (s/GiB) | C/B Schedstat CPU |
| ---: | ---: | ---: | --- | ---: | --- | ---: |
| 300 | 99,124 | 65,533 | 2.477 / 1.537 | -37.93% | 2.484 / 1.541 | -37.94% |
| 450 | 84,177 | 64,018 | 1.975 / 1.251 | -36.66% | 1.982 / 1.257 | -36.55% |
| 600 | 68,861 | 48,008 | 1.396 / 0.740 | -46.99% | 1.404 / 0.744 | -46.96% |

With one pair per rate under `cq-batch`, Arm C's 36.7%–47.0% CPU reduction did not disappear when Arm B batched submission syscalls, indicating the CPU advantage is not solely due to `submit()` syscall count.

## Kernel trace diagnostics (12 runs, 256 MiB = 16,384 measured + 64 warm-up groups)

Three unpaced rounds per `(QD, Arm)` wrapped with `trace-cmd record`. Values are three-round medians. These counts reflect initialized overwrites and do not by themselves establish zero dropped trace events, unwritten-extent behavior, or physical NVMe flush/FUA parity.

| QD | Arm | Durable P99 (µs) | `io_uring_submit_req` | `io_uring_queue_async_work` | `io-wq` worker events | `ext4_sync_file_enter` | `jbd2_start_commit` / `flushing` | `block_rq_issue` RWBS |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 2 | B | 82.1 | 32,896 | 16,448 | 32,896 | 16,449 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |
| 2 | C | 310.8 | 16,448 | 0 | 0 | 1 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |
| 4 | B | 375.0 | 32,896 | 16,448 | 32,896 | 16,449 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |
| 4 | C | 450.2 | 16,448 | 0 | 0 | 1 | 1 / 1 | RS: 16448, WS: 32896, WSM: 3 |

## Data, provenance, and next step

[Runs](runs.csv) contains all 72 runs, [Comparisons](comparisons.csv) contains the all-5-pair C/B and B/A medians, and [Traces](traces.csv) contains the 12 `trace-cmd` summaries. Next step: **M2** (4 KiB initialized overwrites and 4/16 KiB unwritten-extent B/C comparison under [RFC 037 §4.4](../../../../rfcs/037-native-async-durability-primitives.md#44-alternative-research-entry-for-m2-via-m1b)) before any WAL protocol proposal.

| Artifact | Commit | SHA-256 |
| --- | --- | --- |
| durability-perf | 58ad9d0f1ca9d641de14fd95a411fa60f9bef57a | 8b84deef0066e1992aceab88b140ae9a00a593900b8655f0225adb09cff56e8e |
| rfc037-m1b-results.tar.gz | — | 526e9c05ee7f35d1bcd81dde41e6a3910870848d7d263f56a063afe64f5d3272 |
