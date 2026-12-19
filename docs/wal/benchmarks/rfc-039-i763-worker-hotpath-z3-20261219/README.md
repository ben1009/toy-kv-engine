# RFC 039 / Issue #763 — GCP Z3 Worker Hotpath A/B & Direct Tokio Guardrail Benchmark

- **Date**: 2026-12-19
- **Machine**: GCP `z3-highmem-16-highlssd` (`us-east1-b`, Intel Sapphire Rapids, 16 vCPUs pinned via `taskset -c 0-15`, `--tokio-threads 8`)
- **Storage**: Single local Titanium NVMe SSD (`1ssd`), clean `ext4` (`lazy_itable_init=0,lazy_journal_init=0`, `ext4lazyinit` absent)
- **Toolchain**: `rustc 1.102.0-nightly (75a3786af 2026-11-30)` (`nightly-2026-12-01`)
- **Baseline commit**: `1b6bf48e9e465196bbf3e737b47e47bde66f53f9` (before PR #782)
- **Candidate commit**: `98933131fa1102ef0fb9ea5f81edbcf52a30acf2` (with PR #782 merged)
- **Archive SHA-256**: `1f3ec49801732e6b18c606b1ff1fba9e879b9d5246af415350fc13dcfb45a2f8`
- **Common V8 Settings**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`, `writev=8` (default).

---

## 1. Suite 1: PR #782 Worker Hotpath A/B (`1b6bf48e` vs `98933131`, `Direct Tokio = 1`, `write-perf-prod`, 3 counterbalanced reps)

| Workload | `1b6bf48e` TPS | `98933131` TPS | TPS Delta | Wins | CPU/put Delta | P99 Delta | P99.9 Delta |
| :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| `point_c1_long` (100K) | 9,116 | 9,683 | **+6.22%** | 3/3 | -4.58% (66.01 -> 62.99 µs) | -8.03% (0.214 -> 0.197 ms) | -5.57% (0.272 -> 0.257 ms) |
| `point_c32` (100K) | 113,738 | 118,469 | **+4.16%** | 3/3 | -1.14% (33.54 -> 33.16 µs) | -3.48% (0.505 -> 0.488 ms) | +8.65% (0.835 -> 0.907 ms) |
| `point_c128` (100K) | 148,446 | **186,663** | **+25.75%** | 3/3 | -4.86% (34.74 -> 33.05 µs) | **-13.51%** (1.362 -> 1.178 ms) | **-64.64%** (4.044 -> 1.430 ms) |
| `batch64_t16` (320K) | 890,499 | 894,978 | +0.50% | 1/3 | -0.11% (4.96 -> 4.96 µs) | -3.10% (1.683 -> 1.631 ms) | -2.13% (1.742 -> 1.704 ms) |

### Diagnostic Pass (`write-perf-diag`, `Direct Tokio = 1`, 1 rep each)

| Workload | Arm | TPS | `sync_count` | `cqe_count` | `ooo` | `fdatasync_ms` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `point_c1_long` | `base` | 8,558 | 100,000 | 300,000 | 0 | 1,503.0 |
| `point_c1_long` | `cur` | 9,362 | 100,000 | 300,000 | 0 | 1,432.6 |
| `point_c32` | `base` | 105,831 | 8,319 | 51,840 | 5,165 | 336.8 |
| `point_c32` | `cur` | 110,567 | 8,356 | 54,816 | 5,307 | 330.9 |
| `point_c128` | `base` | 143,282 | 3,451 | 30,838 | 6,758 | 273.7 |
| `point_c128` | `cur` | **174,670** | 2,951 | 31,033 | 7,523 | 239.2 |
| `batch64_t16` | `base` | 839,138 | 660 | 3,407 | 2,849 | 54.1 |
| `batch64_t16` | `cur` | 865,235 | 665 | 3,393 | 2,874 | 54.9 |

---

## 2. Suite 2: Stage 1 Direct Tokio Default Guardrail (`98933131`, `Blocking Pool = 0` vs `Direct Tokio = 1`, `write-perf-prod`, 3 counterbalanced reps)

| Workload | `Blocking Pool` TPS | `Direct Tokio` TPS | TPS Delta | Wins | CPU/put Delta | P99 Delta | P99.9 Delta |
| :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| `point_c1_long` (100K) | 8,793 | **9,818** | **+11.66%** | 3/3 | **-22.85%** (79.82 -> 61.58 µs) | **-16.15%** | **-36.47%** |
| `batch16_t16` (320K) | 570,410 | **579,468** | **+1.59%** | 3/3 | -1.30% (6.83 -> 6.74 µs) | -0.85% | **-65.65%** |
| `batch64_t16` (320K) | 880,122 | **905,848** | **+2.92%** | 2/3 | -3.13% (5.03 -> 4.87 µs) | **-45.29%** | **-51.23%** |
| `mixed_t16` (100K) | 254,559 | 253,526 | -0.41% | 1/3 | +0.87% (12.12 -> 12.22 µs) | **-5.88%** | **-4.60%** |

- `point_c1_long` (100K ops, ~10s window) resolves the short-window variance observed in PR #781 (`3/3` wins, `+11.66%` TPS, `-22.85%` CPU/put).
- All batch and mixed guardrails pass with zero throughput regression and lower tail latency.

---

## 3. Suite 3: Stage 2 P2 `TOYKV_BENCH_V8_POINT_DIRECT_FRAME=0 vs 1` (`98933131`, `point_c128`, `Direct Tokio = 1`, `write-perf-diag`, 3 counterbalanced reps)

| Metric | `df_off (0)` | `df_on (1)` | Delta |
| :--- | ---: | ---: | ---: |
| TPS mean | 177,753 | 178,713 | +0.54% (1/3 wins) |
| CPU/put | 37.68 µs | 37.38 µs | -0.79% |
| P99 | 1.260 ms | 1.248 ms | -0.99% |
| P99.9 | 1.486 ms | 1.501 ms | +1.03% |

- The ~0.5% delta is within run-to-run noise; `TOYKV_BENCH_V8_POINT_DIRECT_FRAME` is not promoted to default at this time.
