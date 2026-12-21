# RFC 039 / Issue #763: NativeAsync Default-Selection Experiment (Z3 1 SSD)

- **Source commit**: `d8d60ff764fdce105d5a803975c7626cabbdd30a` (`main` after merging #806 and #805)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs pinned via `taskset -c 0-15`, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, kernel `7.0.0-1021-gcp`, `x86_64`)
- **Matrix**: 40 runs total — **30 formal** (`--release --no-default-features --locked`, 3 cyclic interleaved reps × 2 workloads × 5 arms) + **10 diagnostic** (`--release --features bench --locked`, 1 rep × 2 workloads × 5 arms)
- **Workload**: `wal_async_point`, 1 KiB values, `compaction=none`, `pitr-format=v8`, `--wal --pitr --wal-io-mode parallel`, `num=128000`, `target-sst-size=512 MiB`, `memtable-limit=4`, `tokio-threads=8`, `latency-sample-every=10`
- **Production code changes**: None. No production defaults are modified yet.

## Arms

| Arm | `W` (`TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS`) | `P` (`TOYKV_WAL_V8_NATIVE_PREP_PERMITS`) | Extent (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD`) |
| --- | --- | --- | --- |
| `arm_a` | `512` | `16` | default (`PointOnlyLookahead`) |
| `arm_b` | `512` | default (`4`) | `1` (`Lookahead`) |
| `arm_c` | `128` | `16` | `1` (`Lookahead`) |
| `arm_d` | `256` | `16` | `1` (`Lookahead`) |
| `arm_e` | `512` | `16` | `1` (`Lookahead`) |

## Formal Release Results (3-rep means, `--no-default-features`)

### `c128_point` (C=128)

| Arm | TPS Mean | TPS Median | vs `arm_e` | CPU µs/put | P50 µs | P99 µs | P99.9 µs | Process NVMe MiB/s | Bytes/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` (W=512, P=16, Def) | 189,094.15 | 188,922.22 | −4.90% | 33.376 | 662.55 | 1,299.55 | 1,556.73 | 1,275.54 | 8,692.4 |
| `arm_b` (W=512, P=4, Lookahead) | 194,791.73 | 194,300.63 | −2.03% | **32.027** | 654.02 | 1,290.18 | 1,612.04 | 1,308.50 | 8,721.1 |
| `arm_c` (W=128, P=16, Lookahead) | **199,211.93** | **198,842.11** | **+0.19%** | 32.611 | **625.74** | **1,215.48** | **1,535.65** | 1,339.01 | 8,725.9 |
| `arm_d` (W=256, P=16, Lookahead) | 197,726.05 | 197,419.66 | −0.56% | 32.766 | 630.77 | 1,241.51 | 1,584.30 | 1,327.58 | 8,724.5 |
| `arm_e` (W=512, P=16, Lookahead) | 198,834.91 | 198,226.45 | — | 32.805 | 625.87 | 1,228.96 | 2,528.83 | **1,341.75** | 8,774.6 |

### `c512_point` (C=512)

| Arm | TPS Mean | TPS Median | vs `arm_e` | CPU µs/put | P50 µs | P99 µs | P99.9 µs | Process NVMe MiB/s | Bytes/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` (W=512, P=16, Def) | 228,400.98 | 228,500.00 | −9.77% | 31.848 | 2,116.77 | 4,826.69 | 5,512.48 | 1,436.07 | 8,484.8 |
| `arm_b` (W=512, P=4, Lookahead) | 253,058.76 | **253,312.89** | **−0.02%** | **29.714** | 1,986.13 | 4,270.09 | 5,104.20 | 1,563.49 | 8,488.0 |
| `arm_c` (W=128, P=16, Lookahead) | 204,293.05 | 204,104.60 | −19.29% | 35.641 | 2,464.17 | **3,221.18** | **3,585.12** | 1,359.43 | 8,668.2 |
| `arm_d` (W=256, P=16, Lookahead) | 238,532.40 | 238,076.39 | −5.76% | 31.557 | 2,065.42 | 4,388.32 | 5,257.79 | 1,497.63 | 8,554.3 |
| `arm_e` (W=512, P=16, Lookahead) | **253,120.75** | 252,734.26 | — | 30.146 | **1,901.85** | 4,332.50 | 5,183.58 | **1,565.99** | 8,527.8 |

*(Note: `c128_point` `arm_e` P99.9 mean `2,528.83 µs` was pulled up by a single `4,291.1 µs` rep; the other two reps were `1,824.9` and `1,470.5 µs`.)*

## Diagnostic Results (1 rep each, `--features bench`)

Note: diagnostic runs include instrumentation overhead and are **not** unprofiled throughput scores. `credit_wait_us_per_put` and `prep_wait_us_per_put` are cumulative wait nanoseconds divided by `ops` (128,000), covering all completed acquire attempts including uncontended ones.

### `c128_point` (C=128)

| Arm | Diag TPS | Credit Wait µs/put | Prep Wait µs/put | Extent Entered | Extent BG Wait | Extent BG Mean µs | Avg Group Size | Inflight Max | Inflight Mean | DATA SQEs | Writev SQEs | Fsync SQEs | Drain Cap Hits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` | 175,545.02 | 0.224 | 0.245 | 503 | 457 | 59.43 | 31.94 | 128 | 68.69 | 23,773 | 17,568 | 4,008 | 5,641 |
| `arm_b` | 190,513.74 | 0.256 | **81.789** | 63 | **0** | 0.00 | 37.64 | 128 | 73.95 | 22,165 | 17,095 | 3,401 | 5,594 |
| `arm_c` | 187,831.24 | 0.215 | 0.203 | 74 | **0** | 0.00 | 34.24 | 128 | 70.82 | 24,735 | 18,787 | 3,738 | 6,277 |
| `arm_d` | 194,964.94 | 0.233 | 0.246 | 90 | **0** | 0.00 | 32.05 | 128 | 67.79 | 25,981 | 19,920 | 3,994 | 6,722 |
| `arm_e` | 188,705.24 | 0.255 | 0.233 | 72 | **0** | 0.00 | 34.52 | 128 | 70.63 | 24,336 | 18,686 | 3,708 | 6,258 |

### `c512_point` (C=512)

| Arm | Diag TPS | Credit Wait µs/put | Prep Wait µs/put | Extent Entered | Extent BG Wait | Extent BG Mean µs | Avg Group Size | Inflight Max | Inflight Mean | DATA SQEs | Writev SQEs | Fsync SQEs | Drain Cap Hits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` | 204,467.99 | 0.219 | 0.244 | 343 | 320 | 66.69 | 76.10 | 512 | 218.19 | 14,857 | 11,716 | 1,682 | 2,018 |
| `arm_b` | 240,188.03 | 0.253 | **649.768** | 47 | **0** | 0.00 | **85.45** | 512 | 197.19 | **14,459** | 13,021 | **1,498** | 2,856 |
| `arm_c` | 188,665.30 | **1,571.144** | 0.238 | 54 | **0** | 0.00 | 38.47 | 128 | 75.15 | 24,589 | 20,895 | 3,327 | 6,401 |
| `arm_d` | 224,484.49 | 40.589 | 0.205 | 56 | **0** | 0.00 | 61.57 | 256 | 135.01 | 17,612 | 15,091 | 2,079 | 3,930 |
| `arm_e` | 221,535.69 | 0.264 | 0.250 | 52 | **0** | 0.00 | 57.81 | 512 | 130.45 | 18,125 | 15,490 | 2,214 | 4,190 |

## Key Findings & Default-Selection Recommendation

### 1. At `W=512`, `Extent=Lookahead` drives the gap — `P=4` already matches `P=16`
Comparing `arm_a`, `arm_b`, and `arm_e`:
- **`Extent=Lookahead`** (`arm_a` → `arm_e`): **`+4.9%`** at `C=128` (`189.1K → 198.8K`) and **`+10.8%`** at `C=512` (`228.4K → 253.1K`), eliminating all `320–457` background extent-pending waits (`~59–67 µs` mean wait).
- **`P=4 → 16`** with `Lookahead` (`arm_b` → `arm_e`): **`+2.0%`** at `C=128` (`194.8K → 198.8K`) and **`+0.02%`** at `C=512` (`253.1K → 253.1K`). In fact, `arm_b` (`P=4`) achieved **lower CPU/put** (`29.71 vs 30.15 µs` at `C=512`, `32.03 vs 32.81 µs` at `C=128`) and **better `C=512` batching** in diagnostics (`avg_group_size = 85.45 vs 57.81`, `fsync SQEs = 1,498 vs 2,214`). Raising `P` to `16` eliminates `prep_wait_us_per_put` (`649.8 → 0.25 µs`), which acts as a backpressure valve that slightly *reduces* `C=512` group coalescing when `P=4` already keeps the SSD saturated.

### 2. `W=128 / 256 / 512` Resource vs Throughput Trade-off (with `P=16, Lookahead`)
| `W` | `C=128` TPS (vs `W=512`) | `C=512` TPS (vs `W=512`) | `C=512` P99 µs | `C=512` CPU µs/put | `C=512` Credit Wait µs/put | `C=512` Inflight Mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `128` (`arm_c`) | 199,212 (+0.19%) | 204,293 (**−19.29%**) | **3,221** | 35.64 | 1,571.14 | 75.15 |
| **`256` (`arm_d`)** | **197,726 (−0.56%)** | **238,532 (−5.76%)** | 4,388 | 31.56 | 40.59 | **135.01** |
| `512` (`arm_e`) | 198,835 (ref) | 253,121 (ref) | 4,333 | **30.15** | **0.26** | 130.45 |

- **`W=128`** leaves **~19.3%** throughput on the table at `C=512` (`credit_wait_us_per_put = 1,571 µs`), though it gives the lowest `C=512` P99/P99.9 (`3.22 / 3.59 ms`).
- **`W=256`** hits **99.4%** of `W=512` at `C=128` and **94.2%** at `C=512` (`238.5K TPS`, `1,498 MiB/s` process NVMe write BW) with half the worst-case inflight window/buffer reservation ceiling of `W=512`.
- **`W=512`** reaches peak `C=512` (`253.1K TPS`, `1,566 MiB/s`) with the lowest `CPU/put` (`29.7–30.1 µs`).

### Recommended Candidate Before Guardrail Validation
- **Primary low-footprint candidate**: **`W=256, P=4 (keep default), Extent=Lookahead`** (or compare `W=256/P=4/Lookahead` vs `W=512/P=4/Lookahead` directly in the guardrail suite).
- Do **not** raise `P` from `4 → 16` by default without evidence from Mixed/Batch64/low-concurrency guardrails showing contention — `P=4` already matched `P=16` on `C=512` with lower CPU/put and fewer fsync SQEs.
- Next step: run guardrail validation (`C1`, `C8`, `C16`, `C32`, `Batch64`, `Mixed`, multi-rotation, and quota pressure) before changing production defaults, then proceed to **4 KiB WAL Page Packing**.

## Integrity & Recompute Verification

- Archive: `select-defaults-z3-results.tar.gz` (SHA-256 `72ea99a54e26be03994ce66fe5bda59bb6a839c472c4dfa8394e0055412b387c`, verified `OK` locally)
- `summary.json`: `complete: true`, `planned_runs: 40`, `completed_runs: 40`, `diagnostics_skipped_for_budget: false`
- `remote-exit.json`: `failed: false`, `runs_started: 40`
- Binary SHA-256 verified before every run (`builds.json`: formal `5f890958...`, diag `4a5fd7c2...`)
- `python3 scripts/run_select_defaults_z3.py --recompute <extracted_dir> <out_dir>`: `40/40`, exact diff `0` on `runs.csv` and `summary.json`
- All temporary GCP resources (VM, boot disk, firewall rule, isolated VPC, subnet, routes) destroyed and verified `[]` across all 6 `gcloud` resource types.
