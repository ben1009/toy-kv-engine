# RFC 035 U2b `io-wq` CPU Affinity Ablation (30-Run GCP Study + `tracefs`, 2026-12-11)

> [!NOTE]
> This study evaluates **5 CPU affinity configurations** for `wal-io-worker` and Linux `io_uring` `io-wq` workers on `V8 Native Async Short` ([RFC 035](../../../rfcs/035-native-async-durability-pipeline-and-default.md) U2b) at commit `ca5abd77459ae2fd74ea6a284581cc78f850d0db`. The 30-run performance matrix runs with durability cycle tracing **OFF**, followed by targeted `tracefs` verification on `A_default`, `B_worker_pinned`, and `D_smt_sibling`.

## Environment and Protocol

- **Machine**: GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPU `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 1 socket / 8 cores / 2 threads per core)
- **Verified Live Topology (`lscpu -e` / sysfs)**:
  - `cpu0` (`core_id = 0`, `thread_siblings_list = 0,8`) → `worker_cpu = 0`, `smt_sibling = 8`
  - `cpu1` (`core_id = 1`) → `separate_core = 1`
- **OS / Kernel**: Ubuntu 24.04, Linux `7.0.0-1021-gcp` (`x86_64`)
- **Storage**: 2 × 375 GiB Local NVMe RAID0 (`/dev/md0`, 512 KiB chunks) formatted `ext4` (`rw,relatime,discard,stripe=256`)
- **Source Commit**: `ca5abd77459ae2fd74ea6a284581cc78f850d0db` (`perf/rfc-035-u2b-iowq-affinity-ablation`)
- **Host Qualification Gate (`qual`, `v8_segment`, trace OFF)**:
  - `qual-w16`: `57,981.95 ops/s` (gate `>= 45,000`)
  - `qual-w32`: `71,991.91 ops/s` (gate `>= 58,000`)
- **Ablation Arms (`v8_short`, `TOYKV_BENCH_V8_WORKER_FSYNC_MODE=io_uring`, trace OFF for `u2b-30`)**:
  - **A (`A_default`)**: Default (no `TOYKV_BENCH_IO_WORKER_CPU`, no `TOYKV_BENCH_IOWQ_AFFINITY`)
  - **B (`B_worker_pinned`)**: `TOYKV_BENCH_IO_WORKER_CPU=0`; `io-wq` registered with the unrestricted inherited CPU mask (`0..15`)
  - **C (`C_same_cpu`)**: `TOYKV_BENCH_IO_WORKER_CPU=0`, `TOYKV_BENCH_IOWQ_AFFINITY=cpu:0`
  - **D (`D_smt_sibling`)**: `TOYKV_BENCH_IO_WORKER_CPU=0`, `TOYKV_BENCH_IOWQ_AFFINITY=cpu:8`
  - **E (`E_separate_core`)**: `TOYKV_BENCH_IO_WORKER_CPU=0`, `TOYKV_BENCH_IOWQ_AFFINITY=cpu:1`
- **Matrix (`u2b-30`)**: `Point1` (`--bench wal_concurrent --threads 1 --num 50000`) and `AsyncC16` (`--bench wal_async_point --threads 16 --tokio-threads 4 --num 100000`) × 5 arms × 3 counterbalanced reps = **30 runs** (`30/30` `exit_code = 0`, `0` async blocking fallbacks).
- **Archive Integrity**: `rfc035-u2b-30.tar.gz` SHA-256 `fd6a54b73be555c57ff62a2ee6a13bc43168383828fd3382a73145107739a289`.

## Summary Findings

1. **Pinning `wal-io-worker` and keeping `io-wq` local (same CPU or SMT sibling) eliminates almost the entire cross-core `io-wq` penalty**:
   - In `Point1`, **`B_worker_pinned` improves throughput by `+22.72%`** (`8,110.7` vs `6,609.2 ops/s`), cuts **`CPU/put` by `-23.20%`** (`55.14` vs `71.79 µs`), and cuts **P50 latency by `-20.00%`** (`114.0` vs `142.5 µs`). `C_same_cpu` performs nearly identically (`+22.38%`), and `D_smt_sibling` gains `+18.45%` (`-4.82%` P99).
   - In `AsyncC16`, **`D_smt_sibling` achieves the highest throughput (`+13.22%`, `64,213.3` vs `56,716.1 ops/s`)**, `-4.55%` `CPU/put`, **`-15.46%` P50** (`199.3` vs `235.7 µs`), and **`-5.21%` P99** (`800.6` vs `844.6 µs`), closely followed by `B_worker_pinned` (`+12.85%` throughput, `-6.65%` P99).
   - **`E_separate_core` reproduces `A_default` (`-0.47%` in `Point1`, `+2.18%` in `AsyncC16`)**, confirming that cross-physical-core `io-wq` dispatch and completion handoff caused the `~26 µs` overhead.
2. **Why `B_worker_pinned` matched `C_same_cpu` in `Point1`**:
   - `tracefs` shows that under `B_worker_pinned` (where `wal-io-worker` is pinned to `cpu0` and `io-wq` is allowed on `0..15`), Linux's CFS wake-affine scheduler placed **5,000 / 5,000** `io-wq` `ext4_sync_file` executions onto **`cpu0` (`same_cpu = 100%`)**, cutting `io-wq` dispatch P50 from `15.0 µs` to **`1.0 µs`**, the userspace-vs-kernel gap P50 from `13.55 µs` to **`1.14 µs`**, and `t5_to_t6` Fsync P50 from `29.55 µs` to **`3.14 µs`**.
   - `D_smt_sibling` strictly enforced `submit_cpu = 0` (`5,000/5,000`) and `ext4_cpu = 8` (`5,000/5,000`), cutting `io-wq` dispatch P50 from `15.0 µs` to **`2.0 µs`**, userspace-vs-kernel gap P50 to **`3.46 µs`**, and `t5_to_t6` Fsync P50 to **`6.46 µs`**, while preserving dedicated SMT execution capacity for concurrent `AsyncC16` workloads.

## 30-Run Ablation Results (`u2b-30`, Trace OFF, Median of 3 Reps)

### `Point1` (`--num 50000`, 1 writer)

| Arm | Throughput (`ops/s`) | vs `A_default` | `CPU/put` (`µs`) | vs `A_default` | `P50` (`µs`) | `P99` (`µs`) | Avg `fdatasync_ns` / sync (`µs`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A_default` | `6,609.2` | `0.00%` | `71.79` | `0.00%` | `142.5` | `495.3` | `33.22` |
| `B_worker_pinned` | **`8,110.7`** | **`+22.72%`** | **`55.14`** | **`-23.20%`** | `114.0` | `543.1` | **`8.39`** |
| `C_same_cpu` | `8,088.6` | `+22.38%` | `55.73` | `-22.36%` | **`113.7`** | `529.9` | `9.20` |
| `D_smt_sibling` | `7,828.4` | `+18.45%` | `58.87` | `-18.00%` | `119.3` | **`471.5`** | `12.43` |
| `E_separate_core` | `6,578.2` | `-0.47%` | `72.27` | `+0.68%` | `143.0` | `503.1` | `33.13` |

### `AsyncC16` (`--num 100000`, 16 async tasks / 4 Tokio threads)

| Arm | Throughput (`ops/s`) | vs `A_default` | `CPU/put` (`µs`) | vs `A_default` | `P50` (`µs`) | `P99` (`µs`) | Avg `fdatasync_ns` / sync (`µs`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A_default` | `56,716.1` | `0.00%` | `53.60` | `0.00%` | `235.7` | `844.6` | `40.44` |
| `B_worker_pinned` | `64,006.4` | `+12.85%` | `51.17` | `-4.53%` | `203.0` | **`788.4`** | **`23.27`** |
| `C_same_cpu` | `63,707.5` | `+12.33%` | **`50.83`** | **`-5.17%`** | `202.4` | `849.0` | `23.98` |
| `D_smt_sibling` | **`64,213.3`** | **`+13.22%`** | `51.16` | `-4.55%` | **`199.3`** | `800.6` | `27.04` |
| `E_separate_core` | `57,950.0` | `+2.18%` | `52.84` | `-1.42%` | `234.3` | `847.3` | `40.36` |

## Targeted `tracefs` Verification (`Point1`, `--num 5000`, `0` Overruns / `0` Dropped Events)

| Metric (`µs` unless noted) | `A_default` | `B_worker_pinned` | `D_smt_sibling` | U2b Target |
| --- | ---: | ---: | ---: | ---: |
| `submit_cpu` distribution | `{15: 4347, 1: 528, 14: 124, 8: 1}` | `{0: 5000}` | `{0: 5000}` | — |
| `ext4_cpu` distribution | `{8: 4996, 11: 4}` | `{0: 5000}` | `{8: 5000}` | — |
| `same_cpu` (`submit == ext4`) | `0 / 5,000` (`0.0%`) | `5,000 / 5,000` (`100.0%`) | `0 / 5,000` (`0.0%`) | — |
| `io-wq` dispatch (`queue → ext4_enter`) P50 / mean | `15.00` / `13.47` | **`1.00` / `1.11`** | **`2.00` / `2.78`** | `≤ 5.0` P50 |
| `ext4_sync_file` P50 / mean / P99 | `1.00` / `5.74` / `129.0` | `1.00` / `6.09` / `137.0` | `1.00` / `6.72` / `126.0` | — |
| Kernel `submit → complete` P50 / mean | `16.00` / `19.76` | **`2.00` / `7.43`** | **`3.00` / `9.79`** | — |
| Userspace `t5_to_t6` P50 / mean / P99 | `29.55` / `33.06` / `158.03` | **`3.14` / `8.96` / `141.37`** | **`6.46` / `13.12` / `134.74`** | `≤ 12.0` P50 |
| Userspace-vs-kernel gap P50 / mean | `13.55` / `13.30` | **`1.14` / `1.53`** | **`3.46` / `3.33`** | `≤ 5.0` P50 |

## Next Step

Both `B_worker_pinned` (letting CFS wake-affine place `io-wq` locally while keeping the full CPU mask available under contention) and `D_smt_sibling` (explicitly pinning `io-wq` to the `wal-io-worker` thread's SMT sibling) hit every U2b latency target (`<= 5 µs` dispatch, `<= 5 µs` userspace-vs-kernel gap, `<= 12 µs` Fsync P50) and deliver `+18.5%` to `+22.7%` on `Point1` and `+12.9%` to `+13.2%` on `AsyncC16`. Next, evaluate automatic production topology-aware pinning (e.g., pinning `wal-io-worker` / registering SMT-sibling `io-wq` affinity or `sched_setaffinity` policy) across the full multi-writer `Point1`/`Point8`/`Point16`/`AsyncC16` matrix against `V8 Segment`.
