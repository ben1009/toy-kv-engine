# RFC 039 / Issue #763: W=512 + PointOnlyLookahead Confirmation Suite (Z3 1 SSD)

- **Source commit**: `bd9d73a1c355ddfdf2265995aab0caf88f65cf97` (`main` after merging #809)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs pinned via `taskset -c 0-15`, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, kernel `7.0.0-1021-gcp`, `x86_64`)
- **Matrix**: **36 formal Release runs** (`--release --no-default-features --locked`, 3 Latin-square reps × 4 cells × 3 arms)
- **Peak RSS measurement**: exact child `ru_maxrss` via `os.wait4(proc.pid, 0)` on every run (`peak_rss_mib = ru_maxrss / 1024`)
- **Production code changes**: None. Waiting for review before opening the production default-promotion PR.

## Arms

| Arm | `W` (`TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS`) | `P` (`TOYKV_WAL_V8_NATIVE_PREP_PERMITS`) | Extent (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD`) |
| --- | --- | --- | --- |
| `arm_a` (zero-env) | default (`32`) | default (`4`) | default (`PointOnlyLookahead`) |
| **`arm_b` (candidate)** | **`512`** | **default (`4`)** | **default (`PointOnlyLookahead`)** |
| `arm_c` | `512` | default (`4`) | `1` (`Lookahead`) |

## Formal Release Results (3-rep means, `--no-default-features`)

| Cell | `arm_a` TPS | **`arm_b` TPS** | `arm_c` TPS | **B vs A** | C vs A | B vs C | `arm_a` / **`arm_b`** / `arm_c` RSS MiB | **B−A RSS** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c128_point` | 117,949.4 | **175,367.5** | 195,450.3 | **+48.68%** | +65.71% | −10.28% | 215.3 / **205.9** / 208.4 | **−9.47** |
| `c512_point` | 119,069.9 | **202,234.6** | 258,269.2 | **+69.85%** | +116.91% | −21.70% | 281.5 / **208.2** / 220.4 | **−73.29** |
| **`batch64`** | 1,253,095.3 | **1,257,146.7** | 969,576.2 | **+0.32%** | **−22.63%** | **+29.66%** | 795.3 / **795.7** / 795.7 | +0.45 |
| `mixed` | 154,986.4 | **154,336.9** | 170,713.6 | **−0.42%** | +10.15% | −9.59% | 180.4 / **180.4** / 180.6 | +0.08 |

### Latency, CPU, and Process NVMe Write Metrics (3-rep means)

| Cell | Arm | CPU µs/put | P50 µs | P99 µs | P99.9 µs (mean / median / max) | Process NVMe MiB/s | **Bytes/op** |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c128_point` | A / **B** / C | 36.71 / **33.30** / 32.42 | 1,117.0 / **721.5** / 651.5 | 1,503.5 / **1,465.6** / 1,242.5 | 1,727 / 1,710 / 1,807 · **1,764 / 1,722 / 1,933** · 1,694 / 1,578 / 2,019 | 891.2 / **1,197.4** / 1,311.1 | 9,072.5 / **8,689.1** / 8,721.0 |
| `c512_point` | A / **B** / C | 37.45 / **33.65** / 29.79 | 4,262.1 / **2,485.6** / 1,960.0 | 6,580.8 / **5,010.3** / 4,298.1 | 6,781 / 4,973 / 10,436 · **5,709 / 5,546 / 6,040** · 5,190 / 5,365 / 5,642 | 898.6 / **1,303.4** / 1,581.5 | 9,105.3 / **8,504.2** / 8,486.6 |
| **`batch64`** | A / **B** / C | 4.72 / **4.66** / 5.10 | 794.4 / **792.7** / 1,047.8 | 1,125.0 / **1,125.0** / 1,484.2 | 1,267 / 1,268 / 1,314 · **1,219 / 1,219 / 1,242** · 1,648 / 1,493 / 1,964 | 911.7 / **901.3** / 1,488.8 | 1,147.0 / **1,146.4** / **2,235.1** |
| `mixed` | A / **B** / C | 16.15 / **16.05** / 17.00 | 270.8 / **275.5** / 223.6 | 569.9 / **569.6** / 579.1 | 769 / 782 / 818 · **775 / 745 / 883** · 719 / 752 / 770 | 573.1 / **561.6** / 716.8 | 4,445.6 / **4,365.7** / **5,110.2** |

## Arm B (`W=512, P=4, PointOnlyLookahead`) Acceptance Scorecard

| Criterion | Result | Status |
| --- | --- | --- |
| **`Batch64`**: TPS drop ≤ 3% and `bytes_per_op` ≈ 1,147 B/op | **+0.32% TPS** (`1,257,147` vs `1,253,095 KV/s`), **`1,146.4 B/op`** (vs `1,147.0` on A and `2,235.1` on C) | **PASS** |
| **`C128` / `C512`**: significant gain vs Arm A | **`C128`: +48.68%** (`175,368` vs `117,949`), **`C512`: +69.85%** (`202,235` vs `119,070`), CPU/put −9.3% / −10.1% | **PASS** |
| **`Mixed`**: no obvious regression vs Arm A | **−0.42% TPS** (`154,337` vs `154,986`), `bytes_per_op` **−1.8%** (`4,365.7` vs `4,445.6`), CPU/put −0.6% | **PASS** |
| **`RSS`**: no significant growth vs Arm A | **`−9.47 MiB`** on `C128`, **`−73.29 MiB`** on `C512`, `+0.45 MiB` on `Batch64`, `+0.08 MiB` on `Mixed` | **PASS** |
| **`P99 / P99.9`**: no sustained abnormal regression | `Batch64` P99 `1,125` vs `1,125 µs` (P99.9 `1,219` vs `1,267 µs`); `Mixed` P99 `570` vs `570 µs` (P99.9 `775` vs `769 µs`); `C128` P99 `1,466` vs `1,504 µs` (P99.9 `1,764` vs `1,727 µs`); `C512` P99 `5,010` vs `6,581 µs` (mean P99.9 `5,709` vs `6,781 µs`; median P99.9 `5,546` vs `4,973 µs`, reflecting higher steady inflight queue depth) | **PASS** |

## Root-Cause Isolation Confirmed

With `W=512` held constant (`arm_b` vs `arm_c`):
- **`Extent=Lookahead` (`arm_c`)** is solely responsible for the `Batch64` regression (**−22.63% TPS**, **`1,146.4 → 2,235.1 B/op` = 1.95× write amplification**, plus `Mixed` `+17.1%` bytes/op `4,365.7 → 5,110.2 B/op`).
- **`PointOnlyLookahead` (`arm_b`)** preserves full `Batch64` throughput (`1.26M KV/s`) and minimal write amplification (`1,146 B/op`) while still delivering **+48.7% / +69.9%** `C128`/`C512` point throughput over `W=32`.

## Conclusion & Next Step

All 5 acceptance criteria for **`W=512, P=4, PointOnlyLookahead`** pass. Ready to open the production default-promotion PR (scoping `W=512` to eligible Native Async V8 WAL paths while preserving `Caller`/`Legacy` defaults, `P=4`, and `PointOnlyLookahead`), followed by **4 KiB WAL Page Packing**.

## Integrity & Recompute Verification

- Archive: `confirm-w512-pol-z3-results.tar.gz` (SHA-256 `2bd35f1a3f1183025586ae72de8831294628ef54aeca93e08d9607039293b958`, verified `OK` locally)
- `summary.json`: `complete: true`, `planned_runs: 36`, `completed_runs: 36`
- `remote-exit.json`: `failed: false`, `runs_started: 36`
- Binary SHA-256 verified before every run (`builds.json`: formal `5f890958...`)
- `python3 scripts/run_confirm_w512_pol_z3.py --recompute <extracted_dir> <out_dir>`: `36/36`, exact diff `0` on `runs.csv` and `summary.json`
- All temporary GCP resources (VM, boot disk, firewall rule, isolated VPC, subnet, routes) destroyed and verified `[]` across all 6 `gcloud` resource types.
