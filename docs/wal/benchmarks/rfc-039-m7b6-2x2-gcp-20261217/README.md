# RFC 039 M7b.6 2×2 Diagnostic Report: `writev` Coalescing & Worker Critical-Path Attribution (24 `--features bench` Runs, `c4-standard-24-lssd`, 2026-12-17)

> **Diagnostic-Only Notice**: All 24 runs in this report used a single `--features bench` Release binary with `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` enabled. These numbers are **diagnostic only** and must not be reported as unprofiled non-`bench` throughput scores.

## Verdict & Key Findings

**In 24 counterbalanced `--features bench` diagnostic runs on commit `56fe305c` (`point_c32` and `async_c128`, `tokio=8`, `W=128`, `P=16`, `c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, zero VM-only patches), enabling user-space `writev` coalescing (`TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS=8` vs `1`) lifted `async_c128` diagnostic throughput by `+20.22%` paired on `Direct Mutex` (`119,477.5 -> 145,241.6 ops/s`) and `+20.76%` paired on `BatchSeq16` (`119,163.9 -> 143,907.7 ops/s`), cut DATA SQEs by `~71.3%–71.5%` (`100,000 -> ~28.6K`), cut `sqe_submit` total time nearly in half (`220.04 -> 115.42 ms` on Direct Mutex; `201.65 -> 114.43 ms` on BatchSeq16), and eliminated `BatchSeq16`'s small-write split (`nvme_writes_completed: 86,884 -> 34,231`, `KiB/write: 9.88 -> 24.92 KiB`). On `point_c32`, `writev=8` lifted `Direct Mutex` by `+16.59%` paired (`71,498.2 -> 83,043.2 ops/s`) and `BatchSeq16` by `+4.58%` paired (`76,998.0 -> 79,493.3 ops/s`).**

1. **Why `writev=8` helped both sequencers**:
   - Under `async_c128`, `A1` (`Direct Mutex, wv=8`) reached `145,241.6 ops/s` (`-1.69%` CPU/put, `-12.33%` P99, `-71.28%` SQEs, `-28.88%` NVMe writes) and `B1` (`BatchSeq16, wv=8`) reached `143,907.7 ops/s` (`-4.38%` CPU/put, `-14.94%` P99, `-71.51%` SQEs, `-60.41%` NVMe writes).
   - Because `writev_max_iovecs=1` was hardcoded in non-`bench` builds, even multi-frame `WriteGroup`s (`2–8` frames) were unpacked into individual 4 KiB `Write` SQEs. Enabling `writev=8` collapses those contiguous frames into single `Writev` SQEs at Layer 2 before reaching the kernel block layer.
2. **`worker_critical_path` confirms the worker-idling hypothesis (`B0` vs `A0`, `async_c128`)**:
   - Comparing `B0` (`BatchSeq16, wv=1`) against `A0` (`Direct Mutex, wv=1`), `worker_ppoll_wait` total duration rose `+47.2%` (`179.62 -> 264.48 ms`), `ppoll_wake_command_count` (blocked `ppoll` woken by `eventfd`) rose `+26.4%` (`4,789 -> 6,051`, tracking `worker_eventfd_writes`: `5,335 -> 6,749`), and `ppoll_wake_immediate_command_count` (commands already ready before `ppoll`) fell `-34.0%` (`3,858 -> 2,547`).
   - This confirms that the I/O worker waited in `ppoll` more frequently under `BatchSeq16`, and this co-occurs with `BatchSeq16`'s `~3.5×` higher `fallback_out_of_order_count` (`15,921 -> 54,846`), though a direct causal link between the two has not yet been isolated.
3. **Why `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` should be exposed for non-`bench` A/B qualification**:
   - `Direct Mutex + Direct Tokio + writev=8` (`A1`) achieved `145.2K` diagnostic TPS without `BatchSeq16`'s `94.1–98.9 µs/op` `native_preparation_wait` or `oneshot` handoff overhead. Exposing `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` (default `1`) outside `#[cfg(feature = "bench")]` allows formal non-`bench` Release qualification of `wv=1` vs `wv=8`.

---

## Test Setup & Provenance

- **Commit**: `56fe305c36fefd421941333b7568a0aa3b2efc3e` (PR #757, zero VM-only patches)
- **Workload**: `wal_async_point`, `--path /mnt/test-ssd/work/db`, `--tokio-threads 8`, `--pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --num 100000 --latency-sample-every 10 --output json`
- **Workloads**: `point_c32` (`--threads 32`), `async_c128` (`--threads 128`), 3 counterbalanced reps per arm (cyclic arm rotation across reps, `24` diagnostic runs)
- **Common env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER_MAX=16`, `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`
- **Arms (same `--features bench` binary, switched via env)**:
  - `armA0_mutex_wv1`: `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS=1`
  - `armA1_mutex_wv8`: `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS=8`
  - `armB0_batch16_wv1`: `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=1`, `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS=1`
  - `armB1_batch16_wv8`: `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=1`, `TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS=8`
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, Intel Granite Rapids, Ubuntu 24.04, 4× 375 GiB Local SSDs in RAID-0, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`), pinned via `taskset -c 0-15` (16 vCPUs)
- **Verification & cleanup**: `24/24` completed (`summary.json`: `complete: true`, `planned_runs: 24`, `completed_runs: 24`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 24`), archive SHA-256 `fbab8f0d5f3dfb6438cd540cc50df2177f2903e250981cf0ba5be6bdaa46be70`; all 5 temporary Terraform-managed GCP resources were destroyed and verified absent (`Listed 0 items`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 24 `--features bench` diagnostic run records
- [`summary_medians.csv`](summary_medians.csv) — 8 workload×arm 3-rep medians plus 4 paired `wv=8 vs wv=1` deltas

---

## 3-Rep Medians (`--features bench` Diagnostic Runs)

### `async_c128` (`threads=128`)

| Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | P99 (ms) | P99.9 (ms) | DATA SQEs | NVMe Writes | `KiB/write` | `QD_bn` | `sqe_submit` (ms) | `prep_wait` (µs/op) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `armA0_mutex_wv1` | 119,477.5 | 103,196.6 | 42.20 | 1.990 | 2.487 | 100,000 | 48,642 | 17.74 | 4.08 | 220.04 | 0.25 |
| `armA1_mutex_wv8` | **145,241.6** | 118,521.3 | 41.67 | 1.815 | **2.323** | 28,720 | 35,320 | 24.24 | 2.34 | 115.42 | 0.25 |
| `armB0_batch16_wv1` | 119,163.9 | 103,443.5 | 42.41 | 1.955 | 12.660 | 100,000 | 86,884 | 9.88 | 7.92 | 201.65 | 94.08 |
| `armB1_batch16_wv8` | 143,907.7 | **122,761.2** | **41.08** | **1.773** | 2.570 | **28,488** | **34,231** | **24.92** | **2.05** | **114.43** | 98.92 |

### `point_c32` (`threads=32`)

| Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | P99 (ms) | P99.9 (ms) | DATA SQEs | NVMe Writes | `KiB/write` | `QD_bn` | `sqe_submit` (ms) | `prep_wait` (µs/op) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `armA0_mutex_wv1` | 71,498.2 | 64,076.3 | **38.60** | 1.247 | 1.723 | 100,000 | 67,507 | 13.34 | 2.50 | 236.79 | 0.23 |
| `armA1_mutex_wv8` | **83,043.2** | **75,351.5** | 38.89 | **1.050** | **1.484** | **41,451** | **56,169** | **16.09** | **1.76** | **171.68** | 0.22 |
| `armB0_batch16_wv1` | 76,998.0 | 70,142.1 | 40.37 | 1.058 | 1.678 | 100,000 | 82,554 | 10.99 | 2.89 | 235.79 | 0.61 |
| `armB1_batch16_wv8` | 79,493.3 | 70,572.0 | 39.90 | 1.051 | 1.547 | 43,408 | 57,699 | 15.63 | 1.77 | 178.01 | 0.60 |

### Paired Deltas (`wv=8` vs `wv=1`, Median of 3 Counterbalanced Reps)

| Workload | Comparison | TPS `bench_s` | TPS `elapsed_s` | CPU/put | P99 | DATA SQEs | NVMe Writes |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `async_c128` | `A1 vs A0` (`Direct Mutex`) | +20.22% | +14.85% | -1.69% | -12.33% | -71.28% | -28.88% |
| `async_c128` | `B1 vs B0` (`BatchSeq16`) | +20.76% | +18.67% | -4.38% | -14.94% | -71.51% | -60.41% |
| `point_c32` | `A1 vs A0` (`Direct Mutex`) | +16.59% | +18.79% | +0.75% | -15.84% | -58.55% | -16.56% |
| `point_c32` | `B1 vs B0` (`BatchSeq16`) | +4.58% | +4.63% | -0.85% | -9.10% | -56.59% | -29.93% |

---

## `worker_critical_path` Wakeup & Idle Attribution (`3-Rep Medians`)

| Workload | Arm | `fallback_out_of_order` | `eventfd_notif` | `eventfd_writes` | `ppoll_wait` count | `ppoll_wait` (ms) | `ppoll_wake_cmd` | `ppoll_wake_imm_cmd` | `sqe_submit_calls` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `async_c128` | `armA0_mutex_wv1` | 15,921 | 84,079 | 5,335 | 11,913 | 179.62 | 4,789 | 3,858 | 19,209 |
| `async_c128` | `armA1_mutex_wv8` | 16,820 | 83,180 | 5,969 | 14,304 | 163.80 | 5,399 | 5,456 | 23,817 |
| `async_c128` | `armB0_batch16_wv1` | 54,846 | 45,154 | 6,749 | 13,553 | 264.48 | 6,051 | 2,547 | 19,137 |
| `async_c128` | `armB1_batch16_wv8` | 55,682 | 44,318 | 7,205 | 15,151 | 228.64 | 6,597 | 3,030 | 21,304 |
| `point_c32` | `armA0_mutex_wv1` | 8,600 | 91,400 | 15,293 | 35,162 | 675.78 | 14,073 | 10,056 | 46,906 |
| `point_c32` | `armA1_mutex_wv8` | 9,566 | 90,434 | 15,486 | 33,623 | 530.38 | 13,807 | 8,791 | 47,894 |
| `point_c32` | `armB0_batch16_wv1` | 29,186 | 70,814 | 16,944 | 34,224 | 598.10 | 15,185 | 7,471 | 47,468 |
| `point_c32` | `armB1_batch16_wv8` | 29,763 | 70,237 | 17,820 | 35,784 | 589.98 | 16,037 | 7,961 | 49,393 |

---

## Follow-up / Next Steps

- Expose `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` (default `1`) outside `#[cfg(feature = "bench")]` and run a formal non-`bench` Release A/B qualification (`Direct Mutex + wv=1` vs `Direct Mutex + wv=8`).
- Keep `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER` opt-in (`false` by default) and retain Issue #758 (`RotationRequired` async wait and bounded retry) before any future default promotion.
