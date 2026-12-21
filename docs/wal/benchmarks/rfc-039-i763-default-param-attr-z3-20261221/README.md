# RFC 039 / Issue #763: NativeAsync Default-Parameter Attribution (Z3 1 SSD)

- **Source commit**: `6ff9243b0e1a326dfdf4cfbc1de4cef5f8eac7df` (`main` after merging #803 and #804)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs pinned via `taskset -c 0-15`, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, kernel `7.0.0-1021-gcp`, `x86_64`)
- **Matrix**: 40 runs total — **30 formal** (`--release --no-default-features --locked`, 3 cyclic interleaved reps × 2 workloads × 5 arms) + **10 diagnostic** (`--release --features bench --locked`, 1 rep × 2 workloads × 5 arms)
- **Workload**: `wal_async_point`, 1 KiB values, `compaction=none`, `pitr-format=v8`, `--wal --pitr --wal-io-mode parallel`, `num=128000`, `target-sst-size=512 MiB`, `memtable-limit=4`, `tokio-threads=8`, `latency-sample-every=10`
- **Production code changes**: None. This PR only archives the benchmark report, verified CSV/JSON artifacts, and runner script.

## Correction on Zero-Env Default `W`

At `6ff9243b`, `DEFAULT_PARALLEL_INFLIGHT_TICKETS` in `kv-engine/src/wal/v8/parallel.rs:54` is **`32`** (not `128`).
`DEFAULT_V8_NATIVE_PREP_PERMITS` in `kv-engine/src/mvcc.rs:36` is **`4`**.
The default extent preparation policy in `kv-engine/src/wal/v8/leader.rs:2794` is **`PointOnlyLookahead`**.

`arm_a` sets **zero** `TOYKV_*` environment variables, and all other arms override only the listed knobs:

| Arm | `W` (`TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS`) | `P` (`TOYKV_WAL_V8_NATIVE_PREP_PERMITS`) | Extent (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD`) |
| --- | --- | --- | --- |
| `arm_a` (zero-env) | default (`32`) | default (`4`) | default (`PointOnlyLookahead`) |
| `arm_b` | default (`32`) | `16` | default (`PointOnlyLookahead`) |
| `arm_c` | `512` | default (`4`) | default (`PointOnlyLookahead`) |
| `arm_d` | default (`32`) | default (`4`) | `1` (`Lookahead`) |
| `arm_e` | `512` | `16` | `1` (`Lookahead`) |

## Formal Release Results (3-rep means, `--no-default-features`)

### `c128_point` (C=128)

| Arm | TPS Mean | TPS Median | vs `arm_a` | CPU µs/put | P50 µs | P99 µs | P99.9 µs | Process NVMe MiB/s | Bytes/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` (W=32, P=4, Def) | 119,481.27 | 118,765.53 | — | 36.646 | 1,103.57 | 1,462.95 | 1,733.72 | 900.77 | 9,069.5 |
| `arm_b` (W=32, P=16, Def) | 120,597.10 | 120,467.03 | +0.93% | 36.930 | 1,079.74 | 1,434.20 | 1,648.67 | 913.72 | 9,106.6 |
| `arm_c` (W=512, P=4, Def) | 183,115.14 | 184,432.11 | +53.26% | 33.029 | 700.70 | 1,349.16 | 1,647.91 | 1,246.99 | 8,736.2 |
| `arm_d` (W=32, P=4, Lookahead) | 123,673.04 | 124,191.47 | +3.51% | 36.997 | 1,042.72 | 1,382.61 | 1,986.85 | 936.93 | 9,138.0 |
| `arm_e` (W=512, P=16, Lookahead) | **198,251.56** | **198,487.90** | **+65.93%** | **32.636** | **627.98** | **1,250.80** | 1,763.06 | **1,329.13** | **8,724.7** |

### `c512_point` (C=512)

| Arm | TPS Mean | TPS Median | vs `arm_a` | CPU µs/put | P50 µs | P99 µs | P99.9 µs | Process NVMe MiB/s | Bytes/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` (W=32, P=4, Def) | 121,022.40 | 122,276.06 | — | 37.573 | 4,203.80 | 4,817.66 | 5,152.02 | 910.45 | 9,091.2 |
| `arm_b` (W=32, P=16, Def) | 120,215.60 | 119,766.43 | −0.67% | 37.621 | 4,240.74 | 4,812.77 | 4,983.46 | 904.21 | 9,097.4 |
| `arm_c` (W=512, P=4, Def) | 204,137.67 | 204,420.80 | +68.68% | 33.579 | 2,464.28 | 4,930.21 | 5,756.11 | 1,322.05 | 8,560.8 |
| `arm_d` (W=32, P=4, Lookahead) | 124,189.33 | 124,265.83 | +2.62% | 36.772 | 4,111.06 | 4,539.38 | 4,915.82 | 935.40 | 9,144.7 |
| `arm_e` (W=512, P=16, Lookahead) | **252,983.01** | **252,254.22** | **+109.04%** | **30.044** | **1,886.99** | **4,435.17** | 5,256.72 | **1,552.00** | **8,523.1** |

## Diagnostic Results (1 rep each, `--features bench`)

Note: diagnostic runs include extra instrumentation overhead and are **not** unprofiled throughput scores. `credit_wait_us_per_put` and `prep_wait_us_per_put` are cumulative wait nanoseconds divided by `ops` (128,000), covering all completed acquire attempts including uncontended ones.

### `c128_point` (C=128)

| Arm | Diag TPS | Credit Wait µs/put | Prep Wait µs/put | Extent Entered | Extent BG Wait | Extent BG Mean µs | Avg Group Size | Inflight Max | Inflight Mean | DATA SQEs | Writev SQEs | Fsync SQEs | Drain Cap Hits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` | 109,821.61 | 816.608 | 1.800 | 568 | 441 | 80.20 | 14.08 | 32 | 23.86 | 43,079 | 29,459 | 9,093 | 12,047 |
| `arm_b` | 114,019.94 | 783.786 | 0.218 | 547 | 452 | 79.72 | 14.07 | 32 | 23.94 | 44,701 | 30,470 | 9,098 | 11,971 |
| `arm_c` | 177,843.50 | 0.249 | **78.499** | 534 | 488 | 79.77 | 35.73 | 128 | 71.92 | 21,693 | 16,348 | 3,582 | 5,135 |
| `arm_d` | 116,993.50 | 762.033 | 1.972 | 111 | **0** | 0.00 | 14.10 | 32 | 23.88 | 44,684 | 30,439 | 9,079 | 12,970 |
| `arm_e` | 184,905.72 | 0.249 | 0.222 | 63 | **0** | 0.00 | 34.63 | 128 | 71.21 | 23,709 | 18,163 | 3,696 | 6,087 |

### `c512_point` (C=512)

| Arm | Diag TPS | Credit Wait µs/put | Prep Wait µs/put | Extent Entered | Extent BG Wait | Extent BG Mean µs | Avg Group Size | Inflight Max | Inflight Mean | DATA SQEs | Writev SQEs | Fsync SQEs | Drain Cap Hits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `arm_a` | 113,261.58 | 4,169.897 | 2.253 | 575 | 455 | 85.50 | 13.92 | 32 | 23.83 | 44,163 | 30,136 | 9,195 | 12,255 |
| `arm_b` | 115,803.87 | 4,070.762 | 0.201 | 598 | 471 | 83.53 | 14.07 | 32 | 23.59 | 41,841 | 28,947 | 9,095 | 12,059 |
| `arm_c` | 191,551.76 | 0.244 | **410.108** | 406 | 377 | 86.21 | 52.81 | 512 | 223.14 | 17,694 | 12,676 | 2,424 | 2,619 |
| `arm_d` | 117,640.11 | 4,011.126 | 2.242 | 120 | **0** | 0.00 | 14.10 | 32 | 23.81 | 44,848 | 30,256 | 9,078 | 12,768 |
| `arm_e` | 223,425.54 | 0.253 | 0.225 | 68 | **0** | 0.00 | 57.84 | 512 | 127.29 | 17,707 | 15,403 | 2,213 | 4,222 |

## Attribution Conclusions

1. **`W=32` is the dominant bottleneck.** Raising `W` alone (`arm_a` → `arm_c`, `32 → 512`) lifts formal throughput by **+53.26%** at `C=128` (`119,481 → 183,115 TPS`) and **+68.68%** at `C=512` (`121,022 → 204,138 TPS`). Credit wait collapses from `816.6 / 4,169.9 µs/put` to `0.25 µs/put`, average group size rises from `~14` to `35.7 / 52.8`, and both DATA SQEs and fsync SQEs drop by more than half.
2. **`P=4` becomes the next bottleneck once `W` is raised.** Raising `P` alone (`arm_a` → `arm_b`) yields essentially no gain (`+0.93%` / `−0.67%`) because writers are gated by `W=32` credits. In `arm_c` (`W=512, P=4`), `prep_wait_us_per_put` jumps from `1.8–2.3 µs` to **`78.5 µs`** (`C=128`) and **`410.1 µs`** (`C=512`), then collapses back to **`0.22 µs`** in `arm_e` (`W=512, P=16`).
3. **`Extent=Lookahead` removes background extent-pending waits.** Alone (`arm_a` → `arm_d`), it adds `+3.51%` / `+2.62%` while eliminating all `extent_pending_bg_wait_count` (`441–488 → 0`, removing `~80–86 µs` mean background waits). Combined with `W=512, P=16` (`arm_e`), formal throughput reaches **`198,252 TPS` (`+65.93%`)** at `C=128` and **`252,983 TPS` (`+109.04%`, `1,552 MiB/s` process NVMe write bandwidth)** at `C=512`, matching the tuned #801 results.

Note: `bytes_per_op` remains ~8.5–9.1 KiB for 1 KiB values (whole-process `/proc/diskstats` writes including WAL, metadata, and filesystem overhead), reinforcing that **4 KiB WAL Page Packing** remains the next major write-amplification optimization after default-parameter promotion.

## Next Step

No production defaults were changed here. Before promoting `W=512`, `P=16`, and/or `Extent=Lookahead` as defaults, validate low-concurrency (`C1`/`C8`/`C16`/`C32`), `Batch64`, `Mixed`, and multi-rotation guardrails with the candidate default set.

## Integrity & Recompute Verification

- Archive: `attr-defaults-z3-results.tar.gz` (SHA-256 `25b5f659ac7da0280d366ee9981a8ab318d5f1afc2656baebfcd5bb7774e09b9`, verified `OK` locally)
- `summary.json`: `complete: true`, `planned_runs: 40`, `completed_runs: 40`, `diagnostics_skipped_for_budget: false`
- `remote-exit.json`: `failed: false`, `runs_started: 40`
- Binary SHA-256 verified before every run (`builds.json`: formal `f1c1c2df...`, diag `4232ba9a...`)
- `python3 scripts/run_attr_defaults_z3.py --recompute <extracted_dir> <out_dir>`: `40/40`, zero diff on both `runs.csv` and `summary.json`
- All temporary GCP resources (VM, boot disk, firewall rule, isolated VPC, subnet, routes) destroyed and verified `[]` across all 6 `gcloud` resource types.
