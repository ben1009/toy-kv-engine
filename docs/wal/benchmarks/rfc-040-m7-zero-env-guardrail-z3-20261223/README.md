# RFC 040 M7: Final Zero-Env Production-Default Guardrail — Z3 Single-SSD A/B

- **Pinned commit**: `400e254fc6caf293cf61cabf19711210b07bed4f` (PR #834 merged on `main`)
- **Binary**: single formal Release binary (`--release --no-default-features --locked`), SHA-256 `be926877461de189b42413364e1f3dafeb72cfd19b64e6f53311d8319964d045`
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, `x86_64`)
- **Matrix**: **64 formal Release runs** (`64/64` completed):
  - **54 guardrail runs**: 9 cells × 2 arms × 3 interleaved reps (`AB`, `BA`, `AB`)
  - **10 extended `batch64_long` runs**: `num=768,000` (fits within the 1 GiB PITR single-segment WAL limit) × 2 arms × 5 interleaved reps (`AB`, `BA`, `AB`, `BA`, `AB`)
- **Header-flag verification**: Every `arm_a` run reported `v8_header_flags = 0`; every `arm_b` run reported `v8_header_flags = 1` (`WAL_V8_HEADER_FLAG_PACKED_DATA`).

## Arms

| Arm | Environment | Configuration |
| --- | --- | --- |
| `arm_a` (baseline) | `TOYKV_WAL_V8_DEFERRED_PLACEMENT=0` | Previous production default (`NativeAsync`, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=0`, `flags=0`) |
| **`arm_b` (Zero-Env M7)** | `{}` (zero `TOYKV_*`) | New M7 production default (Deferred Placement + 4 KiB Page Packing + GF(2) CRC32 Delta, `flags=1`) |

## Summary Results (Means)

| Cell | `n` | `arm_a` TPS | **`arm_b` TPS (Zero-Env)** | `B` vs `A` | `B` % of `A` | Wins | `A → B` B/op (`%`) | CPU µs/put (`A → B`) | P99.9 µs mean (`A → B`) |
| --- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| `c1_point_1k` | 3 | 9,128.6 | **10,205.8** | **+11.80%** | 111.80% | 3/3 | 16,986.4 → 16,971.1 (−0.09%) | 64.79 → 59.30 | 364.6 → 339.9 |
| `c16_point_1k` | 3 | 78,735.4 | **82,102.0** | **+4.28%** | 104.28% | 3/3 | 9,756.8 → **5,809.1** (−40.46%) | 34.17 → 33.56 | 929.5 → 845.7 |
| `c128_point_1k` | 3 | 183,436.8 | **205,602.9** | **+12.08%** | 112.08% | 3/3 | 8,698.8 → **3,467.8** (−60.13%) | 33.43 → 31.06 | 1,561.0 → 1,460.3 |
| `c512_point_1k` | 3 | 200,133.2 | **269,061.5** | **+34.44%** | 134.44% | 3/3 | 8,523.3 → **3,032.3** (−64.42%) | 34.22 → **28.23** | 5,719.0 → **3,532.6** |
| `c128_point_256b` | 3 | 185,981.4 | **243,284.3** | **+30.81%** | 130.81% | 3/3 | 8,699.9 → **1,550.1** (−82.18%) | 31.92 → 28.36 | 1,434.2 → 1,390.6 |
| `c512_point_256b` | 3 | 211,910.0 | **287,313.5** | **+35.58%** | 135.58% | 3/3 | 8,503.3 → **1,153.3** (−86.44%) | 32.31 → **26.58** | 5,384.0 → **3,893.5** |
| `batch64` | 3 | 1,256,473.1 | **1,223,535.0** | −2.62% | **97.38%** | 0/3 | 1,145.9 → 1,147.8 (+0.17%) | 4.665 → **4.615** | 1,251.4 → 1,319.1 |
| `mixed` | 3 | 157,068.8 | **163,653.8** | **+4.19%** | 104.19% | 3/3 | 4,433.1 → **3,119.1** (−29.64%) | 16.08 → **14.92** | 658.4 → 668.8 |
| `rotation_c256_1k` | 3 | 206,755.0 | **246,935.9** | **+19.43%** | 119.43% | 3/3 | 8,568.9 → **3,231.2** (−62.29%) | 32.86 → **29.07** | 2,783.5 → **2,154.9** |
| `batch64_long` | 5 | 1,257,318.5 | **1,237,129.1** | −1.61% | **98.39%** | 0/5 | 1,144.3 → 1,146.3 (+0.17%) | 4.687 → **4.533** | 1,221.5 → 1,300.9 |

## `batch64` & `batch64_long` Per-Rep P99.9 Stability (µs)

| Cell | Arm | Per-Rep P99.9 (µs) | Mean | Median | Max | Spikes > 2 ms |
| --- | --- | --- | ---: | ---: | ---: | :---: |
| `batch64` (`num=640,000`) | `arm_a` | `1251.36, 1265.95, 1236.74` | 1,251.35 | 1,251.36 | 1,265.95 | `0/3` |
| `batch64` (`num=640,000`) | `arm_b` | `1308.17, 1332.56, 1316.63` | 1,319.12 | 1,316.63 | 1,332.56 | `0/3` |
| `batch64_long` (`num=768,000`) | `arm_a` | `1209.65, 1227.78, 1237.91, 1186.47, 1245.66` | 1,221.49 | 1,227.78 | 1,245.66 | `0/5` |
| `batch64_long` (`num=768,000`) | `arm_b` | `1320.21, 1273.66, 1300.43, 1275.12, 1335.25` | 1,300.93 | 1,300.43 | 1,335.25 | `0/5` |

Both `batch64` (`97.38%`) and `batch64_long` (`98.39%`) clear the operational ≥97% throughput guardrail with lower CPU/put and **0/8 P99.9 spikes > 2 ms** (the isolated 6.685 ms spike observed once in M6b did not recur). Note that `batch64_long` (`num=768,000`, ~0.62 s measurement / ~0.91 s wall per run across 5 reps) is an extended-repetition check bounded by the 1 GiB PITR single-segment WAL limit, not a long-duration soak test, so tail-latency conclusions should not be over-generalized beyond this window.

## Peak RSS Trade-offs (3-rep / 5-rep means)

- `c512_point_256b`: `157.8 → 198.1 MiB` (`+25.5%`) — higher in-flight ticket residency at +35.6% TPS
- `c128_point_256b`: `181.6 → 210.3 MiB` (`+15.8%`)
- `c512_point_1k`: `207.1 → 221.8 MiB` (`+7.1%`)
- `batch64`: `795.9 → 795.9 MiB` (flat); `batch64_long`: `948.8 → 948.8 MiB` (flat)

> **Device NVMe metric note**: `device_nvme_mib_per_s` and `bytes_per_op` are derived from device-level `/proc/diskstats` (`sectors_written * 512`) over process `wall_s`, so they include filesystem metadata/journal writes.

## Integrity & Cleanup Verification

- Archive: `rfc040-m7-guardrail-z3-results.tar.gz` (SHA-256 `7e69a100a92a0ac9b4df6e00facee9ba8bab6a36314ff1091d93cd8811a3605a`, verified `OK` locally). Both the archive and the extracted per-run `runs/<run_id>/{run-metadata.json,result.json}` files are retained locally outside this git repository (omitted from git due to size).
- `summary.json`: `complete: true`, `planned_runs: 64`, `completed_runs: 64`
- `remote-exit.json`: `failed: false`, `runs_started: 64`, `error: null`
- `python3 scripts/run_m7_guardrail_z3.py --recompute <extracted_dir> <out_dir>`: `64/64` passed (verifying `plan == build_plan()`, `binary_sha256`, `result_sha256`, `toykv_env`, `validate_payload()`, and expected `v8_header_flags`), exact diff `0` on `runs.csv` and `summary.json` (requires the retained local archive above; repository files alone do not include `runs/`).
- All 5 temporary GCP resources destroyed via `terraform destroy` and verified `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.

## Conclusion

Zero-env M7 production defaults (`NativeAsync`, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=0`, Deferred Placement + 4 KiB Page Packing + GF(2) CRC32 Delta) win 8/8 non-batch cells (`24/24` paired reps) and cut high-concurrency write amplification by 60%–86%. For Batch64, `batch64` (`−2.62%`, `97.38%` of baseline) falls slightly outside RFC 040's original M5 `±2%` target, while `batch64_long` (`−1.61%`, `98.39%`) is within `±2%`; both satisfy the operational M6b/M7 guardrail target (`≥97%` of baseline) accepted in review to close RFC 040 and freeze production defaults.
