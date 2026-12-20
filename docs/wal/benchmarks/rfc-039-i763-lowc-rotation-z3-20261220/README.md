# RFC 039 / #763 — V8 Low-Concurrency (`C1/C8/C16/C32`) & Multi-Rotation Validation (Z3 1 SSD)

Follow-up 4-arm validation to [PR #798](../rfc-039-i763-writev-drain-cap-combo-z3-20261220/README.md) at commit `b2accdea00d9dade9845da08c55cb7d11106b3bb`, testing:
1. Whether the earlier 3-rep `c1_point` −10.87% dip under Arm D (`writev=16, cap=0`) was noise or a real regression.
2. Behavior across low concurrency (`C1`, `C8`, `C16`, `C32`) and multi-rotation (`rot16m_c256`, 16 MiB SST target, `memtable_limit=2`, ~8 WAL segment rotations per run).

- **Arm A**: `writev=8`, `drain_cap=unset` (current baseline)
- **Arm B**: `writev=16`, `drain_cap=unset`
- **Arm C**: `writev=8`, `drain_cap=0`
- **Arm D**: `writev=16`, `drain_cap=0`

All 104 runs ran on one `z3-highmem-16-highlssd` (`us-east1-b`, single clean `ext4` `/dev/nvme1n1`, Linux `7.0.0-1021-gcp`), `taskset -c 0-15`, PITR V8 Parallel, Native Async, Direct Tokio, 8 Tokio workers, 1,024-byte values, `P=16`, and no compaction.

## Binary Provenance

- Source commit: `b2accdea00d9dade9845da08c55cb7d11106b3bb` (clean `REPO_DIR` verified before build; inherited `TOYKV_*` env stripped before every run).
- `write-perf-formal` (`--release --no-default-features`): built in `51.17s`, SHA-256 `7c7438b31d8c3de070b9bc96e5d5eac8b553381f65bbb6bc5b664721e2e7ffeb` (recorded in builds.json and each run-metadata.json; --recompute verifies metadata consistency against builds.json, while runtime execution did not re-hash the binary before each run).
- `write-perf-diag` (`--release --features bench`): built in `36.36s`, SHA-256 `5fa0ed9edb139d6148736acbd74288656abedc4129db6984ae563525468072f0` (recorded in builds.json and each run-metadata.json; --recompute verifies metadata consistency against builds.json, while runtime execution did not re-hash the binary before each run).

## Suite 1: Low-Concurrency 4-Arm Formal Matrix (80 runs)

`W=128`, `wal_async_point`, `--release --no-default-features`. `C1` ran 8 Latin-square reps (`32,000` puts, sample every 1); `C8`/`C16` ran 4 reps (`64,000` puts, sample every 1); `C32` ran 4 reps (`128,000` puts, sample every 10).

| C | Arm | `writev` | `cap` | `n` | TPS Mean | Δ vs A | TPS Med | Wins | CPU µs/put | P50 (µs) | P99 (µs) | P99.9 (µs) | P99.9 Max | Process NVMe MiB/s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | A | 8 | `unset` | 8 | 9,750.6 | — | 9,663.2 | — | 63.37 | 99.8 | 189.1 | 230.1 | 249.3 | 156.0 |
| 1 | B | 16 | `unset` | 8 | 9,534.5 | −2.22% | 9,081.4 | 3 / 8 | 64.55 | 102.0 | 195.1 | 237.2 | 256.8 | 150.9 |
| 1 | C | 8 | `0` | 8 | 9,526.7 | −2.30% | 9,636.5 | 4 / 8 | 64.57 | 101.2 | 191.8 | 232.9 | 257.3 | 151.3 |
| 1 | **D** | **16** | **`0`** | 8 | **9,931.0** | **+1.85%** | **9,840.3** | **5 / 8** | **62.32** | **97.7** | 189.3 | 234.8 | 268.7 | **157.0** |
| 8 | A | 8 | `unset` | 4 | 51,527.2 | — | 51,534.2 | — | 36.89 | 141.7 | 348.2 | 416.6 | 441.1 | 485.1 |
| 8 | B | 16 | `unset` | 4 | 51,715.1 | +0.36% | 51,462.4 | 3 / 4 | 36.72 | 141.1 | 340.5 | 408.5 | 423.6 | 486.8 |
| 8 | **C** | 8 | **`0`** | 4 | **53,329.0** | **+3.50%** | **53,476.6** | **4 / 4** | **36.63** | **136.1** | **331.2** | **394.0** | **399.1** | **501.4** |
| 8 | D | 16 | `0` | 4 | 52,594.4 | +2.07% | 52,576.3 | **4 / 4** | 36.77 | 137.7 | 336.6 | 402.7 | 414.8 | 493.8 |
| 16 | A | 8 | `unset` | 4 | 81,912.2 | — | 82,041.6 | — | 33.90 | 176.3 | 409.6 | 472.0 | 505.5 | 669.7 |
| 16 | B | 16 | `unset` | 4 | 81,688.6 | −0.27% | 81,626.7 | 2 / 4 | 34.00 | 176.9 | 412.4 | 478.0 | 490.1 | 668.3 |
| 16 | C | 8 | `0` | 4 | 82,527.7 | +0.75% | 82,289.6 | 3 / 4 | **33.88** | 174.7 | 413.5 | 486.3 | 494.8 | 674.5 |
| 16 | **D** | **16** | **`0`** | 4 | **83,285.7** | **+1.68%** | **83,233.4** | **3 / 4** | 33.89 | **174.2** | **398.9** | **464.7** | 490.7 | **680.2** |
| 32 | A | 8 | `unset` | 4 | 118,144.7 | — | 118,095.4 | — | 33.02 | 251.9 | 489.0 | 822.9 | 868.5 | 917.8 |
| 32 | B | 16 | `unset` | 4 | 119,024.2 | +0.74% | 119,205.8 | 3 / 4 | **32.77** | 250.1 | **485.6** | **739.4** | **769.4** | 924.1 |
| 32 | C | 8 | `0` | 4 | 119,404.4 | +1.07% | 119,324.0 | **4 / 4** | 32.96 | 248.4 | 489.8 | 1,039.3 | 1,277.6 | 926.7 |
| 32 | **D** | **16** | **`0`** | 4 | **120,448.6** | **+1.95%** | **120,455.0** | **4 / 4** | 33.12 | **245.3** | 493.1 | 805.8 | 878.1 | **933.8** |

`Process NVMe MiB/s` divides subprocess-bracketed `/proc/diskstats` written bytes by full subprocess `wall_s` (including DB open/close), so it measures whole-process average write rate rather than benchmark-only device bandwidth.

`C1` per-rep TPS (8 Latin-square reps):
- `arm_a`: `[9263, 10842, 10121, 8751, 8816, 9228, 10063, 10920]`
- `arm_b`: `[10874, 9086, 9975, 8829, 8933, 9076, 9055, 10447]`
- `arm_c`: `[10144, 10012, 10249, 8626, 9968, 9305, 8907, 9003]`
- `arm_d`: `[10917, 8734, 9916, 9007, 9437, 10718, 10955, 9765]`

## Suite 2: Multi-Rotation Formal Matrix (16 runs)

`wal_async_point`, `C=256`, `W=256`, `128,000` puts, `--target-sst-size 16777216 --memtable-limit 2` (~8 WAL segment rotations per run), 4 Latin-square reps.

| Arm | `writev` | `cap` | TPS Mean | Δ vs A | Wins | CPU µs/put | P50 (µs) | P99 (µs) | P99.9 Mean | P99.9 Median | P99.9 Max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 8 | `unset` | 212,462.1 | — | — | 31.99 | 1,190.3 | 2,306.9 | 2,862.0 | 2,867.6 | 2,927.1 |
| B | 16 | `unset` | 224,925.6 | +5.87% | **4 / 4** | 31.41 | 1,102.0 | 2,206.1 | **2,742.4** | **2,742.7** | **2,873.4** |
| C | 8 | `0` | 220,517.1 | +3.79% | **4 / 4** | **31.36** | 1,132.0 | 2,262.4 | 2,793.6 | 2,808.4 | 2,935.2 |
| **D** | **16** | **`0`** | **229,112.1** | **+7.84%** | **4 / 4** | 31.37 | **1,073.7** | **2,192.3** | 2,862.3 | 2,752.4 | 3,409.6 |

## Suite 3: Diagnostic `C1` & `C32` (8 runs — separate instrumented build)

Built with `--release --features bench` and run with `--wal-durability-cycle-trace`, `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`, `TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW=1`, and `TOYKV_BENCH_V8_WORKER_MAX_INFLIGHT_FSYNCS=1` (1 run per arm).

| Cell | Arm | `writev` | `cap` | TPS | syncs | KV/grp | DATA SQEs | writev SQEs | writev bufs | `cap_hits` | `drained` | `deferred` | T4→T5 | T5→T6 | fsync enq→sub |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c1` | A | 8 | `unset` | 8,901.4 | 32,000 | 1.00 | 32,000 | **0** | **0** | **0** | **0** | **0** | 0.79 µs | 14.36 µs | 0.34 µs |
| `c1` | B | 16 | `unset` | 8,462.8 | 32,000 | 1.00 | 32,000 | **0** | **0** | **0** | **0** | **0** | 0.82 µs | 13.99 µs | 0.35 µs |
| `c1` | C | 8 | `0` | 9,469.5 | 32,000 | 1.00 | 32,000 | **0** | **0** | **0** | **0** | **0** | 0.70 µs | 13.10 µs | 0.30 µs |
| `c1` | D | 16 | `0` | 8,038.6 | 32,000 | 1.00 | 32,000 | **0** | **0** | **0** | **0** | **0** | 0.90 µs | 14.13 µs | 0.38 µs |
| `c32` | A | 8 | `unset` | 105,926.0 | 10,584 | 12.09 | 47,584 | 28,067 | 108,483 | 0 | 38,924 | 0 | 4.72 µs | 34.81 µs | 4.21 µs |
| `c32` | B | 16 | `unset` | 106,590.5 | 10,610 | 12.06 | 46,152 | 27,289 | 109,137 | 0 | 40,015 | 0 | 4.79 µs | 33.19 µs | 4.29 µs |
| `c32` | C | 8 | `0` | 108,168.5 | 10,605 | 12.07 | 45,574 | 27,551 | 109,977 | 11,037 | 0 | 37,136 | 2.41 µs | 33.76 µs | 1.88 µs |
| `c32` | D | 16 | `0` | 107,622.2 | 10,580 | 12.10 | **44,366** | **26,732** | **110,366** | 10,889 | 0 | 36,548 | **2.44 µs** | 33.87 µs | **1.92 µs** |

Note: `deferred` accumulates `commands.len()` queue-depth snapshots observed when the drain cap triggers (may include control commands and recount entries across repeated cap hits; not deduplicated DATA groups).

## Key Findings

- **Earlier 3-rep `c1_point` dip is consistent with run-to-run variance rather than a code-path regression**: Diagnostic `C1` proves neither `writev=16` nor `cap=0` ever triggers at `C1` (`writev_sqes = 0`, `cap_hits = 0`, `drained = 0`, `deferred = 0` across all 4 arms). Across 8 Latin-square reps, all 4 arms occupy the same 8.6K–10.9K TPS band, and Arm D led at **+1.85%** (5 / 8 wins, lowest CPU `62.32`, lowest P50 `97.7 µs`). Across the 8 paired reps, the approximate 95% confidence interval spans roughly `−8.7%` to `+13.6%`, so small effects cannot be ruled out strictly.
- **Low-concurrency gains start at `C8`**: At `C8`, `C16`, and `C32`, Arm D won **4/4**, **3/4**, and **4/4** (+2.07%, +1.68%, +1.95%). At `C32`, `cap=0` cut `fsync_enqueue_to_submit` in half (`4.21 → 1.92 µs`), while combining `writev=16` and `cap=0` reduced `DATA SQEs` (`47,584 → 44,366`; `writev=16` alone reached `46,152` and `cap=0` alone reached `45,574`).
- **Multi-rotation gains hold with tight median tails**: In `rot16m_c256` (~8 rotations, ~0.6 s measurement window per run rather than a long-running sustained-write test), Arm D won **4/4** (**+7.84%**, `212,462 → 229,112 TPS`) with lower P99 (`2,306.9 → 2,192.3 µs`) and lower P99.9 median (`2,867.6 → 2,752.4 µs`, ~4% lower), though Arm D's worst-case P99.9 (`3,409.6 µs`) was ~16.5% higher than Arm A (`2,927.1 µs`).

## Reproduction and Artifacts

- Runner: [scripts/run_lowc_z3.py](scripts/run_lowc_z3.py) (pinned to `b2accdea00d9dade9845da08c55cb7d11106b3bb`, dirty-repo rejection, SHA + feature keyed binary cache, `TOYKV_*` env sanitization, fresh `RESULTS_DIR`, `nvme_process_mib_per_s` over full subprocess `wall_s`, hardened `--recompute` checking `binary_sha256`).
- Metadata & data: [builds.json](builds.json), [host-metadata.json](host-metadata.json), [plan.json](plan.json), [runs.csv](runs.csv), [summary.json](summary.json), [remote-exit.json](remote-exit.json).
- Raw archive SHA-256: `5afb2a7ac805f57d07664b582b9e725443b94603495f6b6e47371d8a466a97eb` (verified `OK`).
- Integrity verification: `summary.json` `complete: true` (`104/104`), `remote-exit.json` `failed: false` (`runs_started: 104`), all 104 run IDs verified (`run_id`, `sha`, `arm`, `exit_code == 0`, `binary_sha256`, `ops == expected_ops`).
- After local verification, Terraform destroyed all 5 temporary GCP resources and `gcloud` inventory checks confirmed `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
