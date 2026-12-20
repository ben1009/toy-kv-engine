# RFC 039 / #763 — V8 `writev` × Durability-Ready DATA Drain Cap (Z3 1 SSD)

Follow-up 2×2 + guardrail validation after merging **PR #796** (`84cec332`) and **PR #797** (`4ee0d7bdf80d5b428a3874c8e763e2dcc2314b11`), measuring whether raising `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` (`8 → 16`) and enabling `TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP=0` stack cleanly on Z3 single-SSD workloads.

- **Arm A**: `writev=8`, `drain_cap=unset` (current baseline)
- **Arm B**: `writev=16`, `drain_cap=unset`
- **Arm C**: `writev=8`, `drain_cap=0`
- **Arm D**: `writev=16`, `drain_cap=0`

All 88 runs ran on one `z3-highmem-16-highlssd` (`us-east1-b`, single clean `ext4` `/dev/nvme1n1`, Linux `7.0.0-1021-gcp`), `taskset -c 0-15`, PITR V8 Parallel, Native Async, Direct Tokio, 8 Tokio workers, 1,024-byte values, `P=16`, and no compaction, pinned to commit `4ee0d7bdf80d5b428a3874c8e763e2dcc2314b11`.

## Suite 1: 2×2 Formal Release Matrix (48 runs)

Built with `--release --no-default-features`. Four Latin-square interleaved repetitions per concurrency (`[A,B,C,D]`, `[B,C,D,A]`, `[C,D,A,B]`, `[D,A,B,C]`), `128,000` puts, `W=C`.

| C | Arm | `writev` | `cap` | TPS Mean | Δ vs A | TPS Median | Wins | CPU µs/put | P50 (µs) | P99 (µs) | P99.9 (µs) | Process NVMe MiB/s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | A | 8 | `unset` | 187,607.2 | — | 187,500.8 | — | 33.16 | 659.5 | 1,249.9 | 6,471.5 | 1,275.1 |
| 128 | B | 16 | `unset` | 191,153.4 | +1.89% | 192,036.4 | 3 / 4 | 32.89 | 651.8 | 1,210.2 | 1,544.2 | 1,296.2 |
| 128 | C | 8 | `0` | 196,036.8 | +4.49% | 195,571.1 | **4 / 4** | 33.27 | 636.8 | 1,225.5 | 1,648.7 | 1,321.0 |
| 128 | **D** | **16** | **`0`** | **199,286.6** | **+6.23%** | **198,439.3** | **4 / 4** | 32.92 | **622.0** | 1,238.4 | 3,488.0 | **1,340.4** |
| 256 | A | 8 | `unset` | 210,305.1 | — | 209,938.4 | — | 32.48 | 1,197.7 | 2,276.5 | 2,676.6 | 1,369.6 |
| 256 | B | 16 | `unset` | 223,288.2 | +6.17% | 222,971.5 | **4 / 4** | 32.07 | 1,101.8 | 2,331.0 | 2,966.3 | 1,435.2 |
| 256 | C | 8 | `0` | 219,780.8 | +4.51% | 219,775.5 | **4 / 4** | 32.26 | 1,129.6 | 2,355.1 | 2,922.9 | 1,420.2 |
| 256 | **D** | **16** | **`0`** | **228,229.8** | **+8.52%** | **228,422.9** | **4 / 4** | **32.01** | **1,075.0** | **2,194.4** | 2,815.9 | **1,458.6** |
| 512 | A | 8 | `unset` | 237,386.1 | — | 237,145.4 | — | 31.44 | 2,040.5 | 4,653.6 | 5,348.1 | 1,482.6 |
| 512 | B | 16 | `unset` | 249,667.8 | +5.17% | 250,153.5 | **4 / 4** | **30.31** | 1,928.1 | 4,587.6 | 5,364.0 | 1,543.2 |
| 512 | C | 8 | `0` | 243,134.9 | +2.42% | 243,018.8 | **4 / 4** | 31.18 | 1,969.9 | **4,467.5** | **5,183.9** | 1,511.3 |
| 512 | **D** | **16** | **`0`** | **250,665.1** | **+5.59%** | **250,771.6** | **4 / 4** | 30.50 | **1,923.1** | 4,534.5 | 5,311.3 | **1,555.5** |

`Process NVMe MiB/s` divides subprocess-bracketed `/proc/diskstats` written bytes by full subprocess `wall_s` (including DB open/close), so it measures whole-process average write rate rather than benchmark-only device bandwidth.

## Suite 2: Guardrail & Rotation Formal Release Matrix (36 runs)

Three rotated interleaved repetitions (`[A,C,D]`, `[C,D,A]`, `[D,A,C]`) across Arms A, C, and D (`arm_b` was not included in this suite):
- `c1_point`: `wal_async_point`, `--threads 1 --num 32000 --target-sst-size 536870912`, `W=128`, sample every 1.
- `batch64`: `wal_batch_concurrent`, `--threads 16 --wal-batch-size 64 --num 640000 --target-sst-size 536870912`, `W=128`, sample every 1.
- `mixed`: `wal_mixed_point_batch`, `--threads 16 --mixed-batch-threads 2 --wal-batch-size 16 --num 128000 --target-sst-size 536870912`, `W=128`, sample every 10.
- `rotation_c256`: `wal_async_point`, `--threads 256 --num 128000 --target-sst-size 67108864 --memtable-limit 2`, `W=256`, sample every 10 (reduced from 256K puts to stay within the 1 GiB PITR segment estimator limit).

| Cell | Arm | `writev` | `cap` | TPS Mean | Δ vs A | Wins | CPU µs/put | P50 (µs) | P99 (µs) | P99.9 (µs) | Process NVMe MiB/s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c1_point` | A | 8 | `unset` | 9,960.3 | — | — | 60.94 | 95.4 | 189.9 | 226.8 | 158.0 |
| `c1_point` | C | 8 | `0` | **10,246.7** | **+2.88%** | 2 / 3 | 59.45 | 96.2 | 188.4 | 219.5 | **162.0** |
| `c1_point` | D | 16 | `0` | **8,877.4** | **−10.87%** | **0 / 3** | 66.73 | 110.7 | 214.1 | 271.9 | 140.7 |
| `batch64` | A | 8 | `unset` | 1,020,046.4 | — | — | 5.03 | 988.4 | 1,404.0 | 3,077.1 | 1,537.6 |
| `batch64` | C | 8 | `0` | **1,033,442.3** | **+1.31%** | **3 / 3** | 4.94 | 977.7 | 1,399.8 | 1,527.9 | **1,565.5** |
| `batch64` | D | 16 | `0` | 1,031,428.5 | +1.12% | **3 / 3** | **4.91** | **976.5** | **1,384.5** | **1,489.8** | 1,558.2 |
| `mixed` | A | 8 | `unset` | 169,565.5 | — | — | 16.89 | 226.1 | 546.9 | 691.9 | 715.9 |
| `mixed` | C | 8 | `0` | 169,886.7 | +0.19% | 2 / 3 | 17.03 | 226.2 | 549.2 | 636.6 | 717.9 |
| `mixed` | D | 16 | `0` | **170,830.7** | **+0.75%** | **3 / 3** | 16.89 | **224.9** | 550.7 | 648.5 | **719.3** |
| `rotation_c256` | A | 8 | `unset` | 212,092.9 | — | — | 32.47 | 1,174.0 | 2,285.5 | 2,774.8 | 1,360.1 |
| `rotation_c256` | C | 8 | `0` | 218,235.5 | +2.90% | **3 / 3** | 32.08 | 1,135.8 | 2,400.7 | 3,010.0 | 1,412.8 |
| `rotation_c256` | **D** | **16** | **`0`** | **225,214.3** | **+6.19%** | **3 / 3** | **31.80** | **1,086.3** | 2,327.2 | 4,153.5 | **1,423.4** |

- **`c1_point` guardrail flag**: Arm D (`writev=16, cap=0`) averaged **−10.87%** (0 / 3 wins) with high variance across reps (`[10443.8, 7788.4, 8400.0]`) vs Arm A (`[10556.3, 9578.9, 9745.7]`) and Arm C (`[9498.5, 10620.7, 10621.0]`). Because `arm_b` (`writev=16, unset`) was not included in Suite 2, a dedicated 4-arm `c1_point` follow-up is needed before changing the `writev` default.

## Suite 3: Diagnostic C512 (4 runs — separate instrumented build)

Built with `--release --features bench` and run with `--wal-durability-cycle-trace`, `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`, `TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW=1`, and `TOYKV_BENCH_V8_WORKER_MAX_INFLIGHT_FSYNCS=1` (1 run per arm).

| Arm | `writev` | `cap` | TPS | Δ vs A | KV/grp | DATA SQEs | writev SQEs | writev bufs | `cap_hits` | `drained` | `deferred` | T4→T5 | T5→T6 | fsync enq→sub | front enq→sub |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 8 | `unset` | 211,846.6 | — | 72.19 | 23,258 | 19,674 | 124,416 | 0 | 58,846 | 0 | 44.92 µs | 108.72 µs | 44.36 µs | 13.12 µs |
| B | 16 | `unset` | 221,863.9 | +4.73% | 71.19 | 16,498 | 13,939 | 125,441 | 0 | 54,254 | 0 | 32.58 µs | 109.26 µs | 32.03 µs | 11.79 µs |
| C | 8 | `0` | 220,896.9 | +4.27% | 78.96 | 21,817 | 19,241 | 125,424 | 3,084 | 0 | 54,303 | **2.38 µs** | 148.87 µs | **1.87 µs** | **0.98 µs** |
| **D** | **16** | **`0`** | **221,857.6** | **+4.73%** | 72.15 | **15,272** | **13,373** | **126,101** | 3,370 | 0 | 51,393 | **2.52 µs** | 132.19 µs | **2.00 µs** | **1.01 µs** |

Note: `deferred` accumulates `commands.len()` queue-depth snapshots observed when the drain cap triggers (may include control commands and recount entries across repeated cap hits; not deduplicated DATA groups).

## Key Takeaways

- **Partial additivity at C512**: Enabling `cap=0` on top of `writev=16` added **+0.40%** (`249,667.8 → 250,665.1` TPS) at C512; the two optimizations are not fully additive at high concurrency.
- **Stackable concurrent point gains**: Arm D (`writev=16, cap=0`) beat Arm A **4/4** at C128 (**+6.23%**), C256 (**+8.52%**), and C512 (**+5.59%**, **250,665 TPS**), **3/3** on `batch64` (**+1.12%**), **3/3** on `mixed` (**+0.75%**), and **3/3** on `rotation_c256` (**+6.19%**), cutting `DATA SQEs` by **−34.3%** (`23,258 → 15,272`) and `fsync_enqueue_to_submit` by **−95.5%** (`44.36 → 2.00 µs`).
- **`T5 → T6` overlap hypothesis**: Under `cap=0`, `T5 → T6` rose (`108.72 → 148.87 µs` in Arm C and `132.19 µs` in Arm D). Shifting pre-submit work into the `Fsync` window is consistent with the data, though the trace cannot separate kernel/device contention from worker CQE processing delay.
- **Physical write volume unchanged**: At C512, whole-process device writes per put remained essentially unchanged (`8.29 → 8.32 KiB/put`, measured from subprocess `/proc/diskstats` rather than pure WAL write amplification). These optimizations reduce SQE and scheduling overhead rather than physical bytes written, motivating WAL Record Page Packing next.
- **Arm C (`writev=8, cap=0`) and tail-latency caveats**: Arm C improved **mean throughput** across all tested cells (including `c1_point` `+2.88%`), but this does not imply zero tail-latency regression — C256 Arm C P99.9 rose ~9.2% (`2,676.6 → 2,922.9 µs`), and `rotation_c256` Arm D P99.9 rose ~49.7% (`2,774.8 → 4,153.5 µs`, driven by a `6.51 ms` rep2 outlier). Keep defaults unchanged until the `c1_point` variance under `writev=16` and rotation tail latencies are investigated.

## Reproduction and Artifacts

- Source commit: `4ee0d7bdf80d5b428a3874c8e763e2dcc2314b11`, recorded in [builds.json](builds.json) and [host-metadata.json](host-metadata.json).
- Runner: [scripts/run_combo_z3.py](scripts/run_combo_z3.py) (pinned to `4ee0d7bdf80d5b428a3874c8e763e2dcc2314b11`; requires a fresh `RESULTS_DIR`; computes `nvme_process_mib_per_s` over full subprocess `wall_s`; `--recompute` honors `remote-exit.json` and validates per-run `run_id`, `sha`, `arm`, `exit_code == 0`, and `ops == entry["num"]`).
- Binary provenance note: Archived [builds.json](builds.json) records `formal_build_s: 0.0` and `diag_build_s: 0.0` because the two binaries were compiled earlier in the same freshly provisioned disposable VM session at `4ee0d7bdf80d5b428a3874c8e763e2dcc2314b11` (during the aborted v1/v2 attempts before `combo-z3-v3`) and reused without a SHA-keyed cache or binary checksum. [scripts/run_combo_z3.py](scripts/run_combo_z3.py) was hardened post-run to key cached binaries by `<sha>-<feature>` and verify/record `formal_bin_sha256`, `diag_bin_sha256`, and per-run `binary_sha256`.
- Data & exit record: [plan.json](plan.json), [runs.csv](runs.csv), [summary.json](summary.json), [remote-exit.json](remote-exit.json).
- Raw archive SHA-256: `87da2e95b41103f9b388b8951c1f42b8efa9f77c414d494d486ccebfba44edd0` (verified `OK`).
- Integrity verification: `summary.json` `complete: true` (`88/88`), `remote-exit.json` `failed: false` (`runs_started: 88`), all 88 run IDs verified with `result.json` + matching `run-metadata.json`.
- After local verification, Terraform destroyed all 5 temporary GCP resources and `gcloud` inventory checks confirmed `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
