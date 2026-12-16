# RFC 039 M7b.5 Experiment 3: 2×2 Sequencer × Executor Factorial (20 Non-`bench` Release Runs, `c4-standard-24-lssd`, 2026-12-16)

## Verdict & Key Findings

**In 20 unprofiled non-`bench` Release runs at `tokio = 8, Async C128, W=128, P=16` (`c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, commit `a8c5d857`), the 2×2 factorial cleanly isolates the two orthogonal effects: the `Atomic Gate` (`write_v8_point_ordered`) causes the ~25% throughput collapse (`B vs A: -24.59%`, `D vs C: -24.66%`, `0/5` wins on both executors), while removing the Blocking Pool (`Tokio Task`) cuts `CPU/put` by nearly half (`-49.13%`, `73.06 -> 36.89 µs`) and improves `P99` (`-13.24%`, `1.991 -> 1.728 ms`) with only a `-5.31%` TPS cost (`134,443.7 -> 125,174.4 ops/s`).**

1. **Sequencer effect (`Atomic Gate` vs `Mutex`, holding executor fixed)**:
   - On Blocking Pool (`B vs A`): TPS drops **`-24.59%`** (`134,443.7 -> 101,857.2 ops/s`, `0/5` wins), `CPU/put` rises `+8.68%` (`73.06 -> 78.96 µs`), `P99` rises `+40.40%` (`1.991 -> 2.755 ms`), `P99.9` rises `+108.83%` (`3.409 -> 7.120 ms`), and `nvme_writes_per_op` jumps from `0.631` (`13.48 KiB/write`) to `0.795` (`10.85 KiB/write`).
   - On Tokio Task (`D vs C`): TPS drops **`-24.66%`** (`125,174.4 -> 95,466.8 ops/s`, `0/5` wins), `CPU/put` rises `+23.90%` (`36.89 -> 45.95 µs`), `P99` rises `+71.87%` (`1.728 -> 3.024 ms`), `P99.9` rises `+163.50%` (`2.189 -> 6.032 ms`), and `nvme_writes_per_op` jumps from `0.481` (`17.73 KiB/write`) to `0.785` (`10.93 KiB/write`).
   - NVMe per-write latency (`wlat`) remains essentially unchanged (`0.053–0.054 ms` on `Mutex` vs `0.059–0.060 ms` on `Atomic Gate`), confirming that the regression originates upstream in the `Atomic Gate` / `write_v8_point_ordered` path rather than storage hardware saturation.
2. **Executor effect (`Tokio Task` vs `Blocking Pool`, holding sequencer fixed)**:
   - On `Mutex` (`C vs A`): removing the Blocking Pool reduces `CPU/put` by **`-49.13%`** (`73.06 -> 36.89 µs`), lowers `P99` by **`-13.24%`** (`1.991 -> 1.728 ms`) and `P99.9` by **`-35.38%`** (`3.409 -> 2.189 ms`), and improves NVMe write coalescing (`0.631 -> 0.481` writes/op, `13.48 -> 17.73 KiB/write`), at `-5.31%` TPS (`134,443.7 -> 125,174.4 ops/s`, `0/5` wins).
   - On `Atomic Gate` (`D vs B`): removing the Blocking Pool reduces `CPU/put` by **`-42.29%`** (`78.96 -> 45.95 µs`), at `-5.84%` TPS (`101,857.2 -> 95,466.8 ops/s`, `0/5` wins) and `+8.48%` `P99` (`2.755 -> 3.024 ms`).
3. **Implication for next optimization step**:
   - `Mutex + Tokio Task` (`armC_mutex_tokio`) already captures the `-49.13%` CPU/put win and `-13.24%` `P99` improvement without the `-25%` `Atomic Gate` collapse. Future work should keep direct `Tokio Task` execution while investigating why `write_v8_point_ordered` (`Atomic Gate` + `Bounded Bypass`) degrades batching (`writes/op` `0.481 -> 0.785`) and throughput by ~25%.

---

## Test Setup & Provenance

- **Commit**: `a8c5d8575109262f3995a5545b1d58d576b3b2c9` (PR #749)
- **2×2 Factorial Arms (5 counterbalanced reps each = 20 runs)**:
  - `armA_mutex_blocking`: `Mutex` sequencer + `Blocking Pool` executor (`--no-default-features`)
  - `armB_atomic_blocking`: `Atomic Gate` sequencer + `Blocking Pool` executor (`--no-default-features --features async-admission`, VM-only patch SHA-256 `509e983e868d48feb236ff67737275c232853d3e613ae46ca6537cdbdeaddd75`)
  - `armC_mutex_tokio`: `Mutex` sequencer + `Tokio Task` executor (`--no-default-features --features async-admission`, VM-only patch SHA-256 `962ba9452749cdd980d9c3868c73f4f974aa10fd1f409759e1334982a75b81c5`)
  - `armD_atomic_tokio`: `Atomic Gate` sequencer + `Tokio Task` executor (`--no-default-features --features async-admission`)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, 4× 375 GiB Local SSDs in RAID-0 `/dev/md/test-ssd`, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`)
- **CPU pinning**: `taskset -c 0-15` (16 vCPUs)
- **Binary**: non-`bench` Release (verified `wal_runtime_counters_available: false` in all 20 run JSONs)
- **Fixed Workload**: `wal_async_point`, `--threads 128`, `--tokio-threads 8`, `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`, `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`.
- **Raw archive verification**: `20/20` completed (`summary.json`: `complete: true`, `planned_runs: 20`, `completed_runs: 20`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 20`), archive SHA-256 `7c9cd00878a7a4f462b63012ed56bf20fae587a40fc3d443d406d29a528f830a`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 20 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 4-arm 5-rep medians plus 5 paired deltas

---

## 4-Arm Medians (5 Reps Each, Non-`bench` Release, `tokio=8 Async C128 W128 P16`)

| Arm | Sequencer | Executor | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | Cores `bn / el` | P99 (ms) | P99.9 (ms) | BW `bn / el` (MiB/s) | `QD_bn` | `wlat` (ms) | `writes/op` | `KiB/write` |
| :--- | :---: | :---: | ---: | ---: | ---: | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `armA_mutex_blocking` | `mutex` | `blocking` | **134,443.7** | **110,378.1** | 73.06 | `9.79 / 8.00` | 1.991 | 3.409 | `1116.1 / 919.5` | 4.56 | 0.054 | 0.631 | 13.48 |
| `armB_atomic_blocking` | `atomic` | `blocking` | 101,857.2 | 89,748.5 | 78.96 | `8.07 / 7.07` | 2.755 | 7.120 | `858.4 / 756.9` | 4.89 | 0.060 | 0.795 | 10.85 |
| `armC_mutex_tokio` | `mutex` | `tokio` | 125,174.4 | 103,940.9 | **36.89** | `4.61 / 3.83` | **1.728** | **2.189** | `1043.6 / 865.7` | 3.12 | 0.053 | **0.481** | **17.73** |
| `armD_atomic_tokio` | `atomic` | `tokio` | 95,466.8 | 85,204.5 | 45.95 | `4.37 / 3.89` | 3.024 | 6.032 | `799.8 / 713.8` | 4.42 | 0.059 | 0.785 | 10.93 |

---

## Paired Deltas (Median of 5 Counterbalanced Reps)

| Comparison | Isolated Factor | TPS `bench_s` | Wins | CPU/put | P99 | P99.9 | QD |
| :--- | :--- | ---: | :---: | ---: | ---: | ---: | ---: |
| `B_vs_A` (`atomic+blocking` vs `mutex+blocking`) | Sequencer (`Atomic Gate` on Blocking Pool) | -24.59% | 0/5 | +8.68% | +40.40% | +108.83% | +10.84% |
| `C_vs_A` (`mutex+tokio` vs `mutex+blocking`) | Executor (`Tokio Task` on `Mutex`) | -5.31% | 0/5 | -49.13% | -13.24% | -35.38% | -31.15% |
| `D_vs_A` (`atomic+tokio` vs `mutex+blocking`) | Combined (`Atomic Gate` + `Tokio Task`) | -28.99% | 0/5 | -37.11% | +52.67% | +81.42% | -1.10% |
| `D_vs_B` (`atomic+tokio` vs `atomic+blocking`) | Executor (`Tokio Task` on `Atomic Gate`) | -5.84% | 0/5 | -42.29% | +8.48% | -20.01% | -9.73% |
| `D_vs_C` (`atomic+tokio` vs `mutex+tokio`) | Sequencer (`Atomic Gate` on `Tokio Task`) | -24.66% | 0/5 | +23.90% | +71.87% | +163.50% | +41.52% |
