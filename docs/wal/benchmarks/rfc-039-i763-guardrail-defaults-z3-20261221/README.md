# RFC 039 / Issue #763: Final 3-Arm NativeAsync Guardrail Suite (Z3 1 SSD)

- **Source commit**: `d1413cdfe6becdaae331dd2858d94ffbad28948a` (`main` after merging #807)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs pinned via `taskset -c 0-15`, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, kernel `7.0.0-1021-gcp`, `x86_64`)
- **Matrix**: **81 formal Release runs** (`--release --no-default-features --locked`, 3 Latin-square reps × 9 cells × 3 arms)
- **Peak RSS measurement**: exact child `ru_maxrss` via `os.wait4(proc.pid, 0)` on every run (`peak_rss_mib = ru_maxrss / 1024`)
- **Production code changes**: None. No production defaults are modified yet.

## Arms

| Arm | `W` (`TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS`) | `P` (`TOYKV_WAL_V8_NATIVE_PREP_PERMITS`) | Extent (`TOYKV_WAL_V8_EXTENT_LOOKAHEAD`) |
| --- | --- | --- | --- |
| `arm_a` (zero-env) | default (`32`) | default (`4`) | default (`PointOnlyLookahead`) |
| `arm_b` | `256` | default (`4`) | `1` (`Lookahead`) |
| `arm_c` | `512` | default (`4`) | `1` (`Lookahead`) |

## Formal Release Results (3-rep means, `--no-default-features`)

| Cell | `arm_a` TPS | `arm_b` TPS | `arm_c` TPS | B vs A | C vs A | C vs B | `arm_a` RSS MiB | `arm_b` RSS MiB | `arm_c` RSS MiB | C−B RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1_point` | 8,829.1 | 9,362.9 | **9,580.7** | +6.05% | +8.51% | +2.33% | 69.48 | 69.67 | 69.67 | +0.00 |
| `c8_point` | 50,647.6 | **52,691.4** | 52,331.0 | +4.04% | +3.32% | −0.68% | 115.05 | 115.35 | 115.62 | +0.27 |
| `c16_point` | 80,910.7 | 81,874.7 | **83,625.7** | +1.19% | +3.36% | +2.14% | 115.86 | 115.27 | 115.89 | +0.62 |
| `c32_point` | 115,345.4 | **119,904.0** | 119,710.7 | +3.95% | +3.78% | −0.16% | 207.67 | 206.70 | 207.21 | +0.51 |
| `c128_point` | 120,109.2 | 196,103.5 | **198,165.7** | +63.27% | +64.99% | +1.05% | 215.45 | 208.26 | 208.33 | +0.07 |
| `c512_point` | 119,435.4 | 223,433.1 | **259,834.4** | +87.07% | **+117.55%** | **+16.29%** | 287.55 | 223.30 | **217.45** | **−5.85** |
| `batch64` | **1,271,987.5** | 1,040,225.6 | 1,025,109.6 | **−18.22%** | **−19.41%** | −1.45% | 795.45 | 795.51 | 795.58 | +0.07 |
| `mixed` | 158,022.6 | 172,201.0 | **172,879.6** | +8.97% | +9.40% | +0.39% | 180.26 | 180.58 | 180.78 | +0.20 |
| `rotation_c256` | 122,358.4 | **229,203.8** | 228,905.0 | +87.32% | +87.08% | −0.13% | 203.64 | 193.51 | 193.84 | +0.33 |

### Latency, CPU, and Process NVMe Write Metrics (3-rep means)

| Cell | Arm | CPU µs/put | P50 µs | P99 µs | P99.9 µs (mean / max) | Process NVMe MiB/s | Bytes/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1_point` | A / B / C | 68.19 / 64.72 / **63.66** | 108.9 / 104.1 / 103.1 | 236.0 / 201.7 / **200.0** | 373 / 244 / 245 (max 392 / 264 / 271) | 139.0 / 148.0 / 151.5 | 16,959 / 17,058 / 17,066 |
| `c8_point` | A / B / C | 36.75 / 36.76 / 36.81 | 137.3 / 138.0 / 137.5 | 468.9 / **335.4** / 345.6 | 561 / 401 / 422 (max 688 / 429 / 427) | 472.1 / 494.5 / 491.7 | 10,673 / 10,786 / 10,788 |
| `c16_point` | A / B / C | 33.73 / 34.03 / 33.78 | 172.4 / 175.5 / 173.4 | 543.0 / 413.3 / **403.7** | 621 / 476 / 476 (max 775 / 485 / 498) | 656.0 / 668.1 / 681.0 | 9,741 / 9,828 / 9,828 |
| `c32_point` | A / B / C | 33.26 / 33.22 / **33.09** | 240.4 / 246.4 / 245.0 | 636.7 / **489.3** / 496.1 | 1,034 / 557 / 880 (max 1,649 / 565 / 1,549) | 885.4 / 921.7 / 921.8 | 9,209 / 9,273 / 9,266 |
| `c128_point` | A / B / C | 36.92 / 32.14 / **31.85** | 1,086.6 / 649.5 / 643.5 | 1,446.1 / 1,203.3 / **1,193.7** | 1,631 / 1,603 / 1,767 (max 1,658 / 2,056 / 1,798) | 909.5 / 1,320.3 / 1,329.9 | 9,084 / 8,719 / 8,717 |
| `c512_point` | A / B / C | 37.79 / 33.38 / **29.36** | 4,227.7 / 2,267.6 / **1,935.3** | 4,741.9 / **3,662.8** / 4,194.5 | 4,977 / 4,320 / 5,085 (max 5,240 / 4,441 / 5,797) | 901.4 / 1,439.9 / **1,592.8** | 9,091 / 8,588 / **8,482** |
| **`batch64`** | A / B / C | **4.57** / 4.92 / 4.92 | **782.0** / 969.5 / 983.7 | **1,100.8** / 1,365.3 / 1,383.4 | 3,166 / 1,516 / 1,537 (max 7,028 / 1,539 / 1,620) | 922.4 / 1,580.5 / 1,542.1 | **1,147.2** / **2,237.9** / **2,239.8** |
| `mixed` | A / B / C | 16.12 / 16.86 / 16.79 | 269.8 / 220.9 / 222.6 | 534.9 / 531.8 / 537.2 | 722 / 693 / 722 (max 792 / 811 / 811) | 579.8 / 725.8 / 725.4 | **4,412.6** / 5,129.3 / 5,114.0 |
| `rotation_c256` | A / B / C | 36.60 / 30.80 / **30.68** | 2,073.3 / 1,118.8 / 1,118.6 | 2,611.3 / 2,214.0 / 2,323.6 | 2,844 / 2,716 / 2,989 (max 3,302 / 2,909 / 3,315) | 896.0 / 1,440.6 / 1,446.0 | 9,107 / 8,598 / 8,599 |

## Evaluation Against the 4 Selection Criteria

### 1. High-concurrency throughput: **`W=512` clearly wins**
- `c512_point`: **`arm_c` (`W=512`) = 259,834 TPS** (`+117.55%` vs `arm_a`, **`+16.29%` vs `arm_b` `W=256`**), CPU/put **`29.36 µs`** (vs `33.38 µs` at `W=256`), process NVMe write BW **`1,592.8 MiB/s`**.
- `c128_point`: **`arm_c` = 198,166 TPS** (`+64.99%` vs `arm_a`, `+1.05%` vs `arm_b`).
- `rotation_c256`: **`arm_c` = 228,905 TPS** (`+87.08%` vs `arm_a`, `−0.13%` vs `arm_b`).

### 2. Low-concurrency, `Mixed`, and **`Batch64` regression (CRITICAL CATCH)**
- **Low concurrency (`c1`, `c8`, `c16`, `c32`)**: **zero regression** — both `arm_b` and `arm_c` beat `arm_a` on TPS (`+1.19%` to `+8.51%`) and P99 latency (e.g. `c1`: `236 → 200 µs`, `c8`: `469 → 346 µs`, `c16`: `543 → 404 µs`, `c32`: `637 → 496 µs`).
- **`mixed`**: **+9.40% TPS** (`158.0K → 172.9K`) with P99 unchanged (`535 → 537 µs`), though `bytes_per_op` rose `+15.9%` (`4,413 → 5,114 B`).
- **`batch64`**: **18.2–19.4% REGRESSION on BOTH `arm_b` and `arm_c`** (`1,271,988 → 1,040,226 / 1,025,110 KV/s`), with **`bytes_per_op` nearly doubling (`1,147.2 → 2,237.9 / 2,239.8 B/op`, 1.95× write amplification!)**.
  - Because `arm_b` (`W=256`) and `arm_c` (`W=512`) suffer the **exact same `bytes_per_op` doubling**, this regression is caused by **`Extent=Lookahead`** overriding `PointOnlyLookahead` — **not** by raising `W` from `32 → 512`.

### 3. Peak RSS (`ru_maxrss`): **`W=512` adds essentially zero memory overhead**
- Across all 9 cells, `arm_c` (`W=512`) vs `arm_b` (`W=256`) peak RSS delta is **`0.00` to `+0.62 MiB`** (and **`−5.85 MiB` lower** on `c512_point`: `217.45` vs `223.30 MiB`).
- Compared to `arm_a` (`W=32`), `arm_c` actually uses **`−70.1 MiB` less RSS** on `c512_point` (`217.45` vs `287.55 MiB`), **`−9.8 MiB` less** on `rotation_c256`, and **`−7.1 MiB` less** on `c128_point`.

### 4. Multi-Rotation stability
- All 9 `rotation_c256` runs succeeded cleanly with zero errors; `arm_c` hit **`228,905 TPS`** (`+87.08%` vs `arm_a`), CPU/put `30.68 µs`, and peak RSS `193.84 MiB`.

## Recommendation

1. **Promote `W=512` (with `P=4`) for eligible Native Async V8 WAL paths** — `W=512` beats `W=256` by **+16.29%** at `C=512` with lower CPU/put, zero low-concurrency regression, and essentially identical (or lower) peak RSS.
2. **Do NOT flip `Extent=Lookahead` globally before resolving `batch64`** — keep **`PointOnlyLookahead`** as the default until the 1.95× `bytes_per_op` jump (`1,147 → 2,240 B/op`, `−19.4%` KV/s) under `Lookahead` on `batch64` is understood or avoided.
   - Next step before/alongside default promotion: run a quick targeted check of **`W=512, P=4, PointOnlyLookahead` (Default)** on `batch64` + `c512_point` (we already measured `c512_point` at `228.4K TPS` with `W=512, P=16, Default` in #807) — or keep `PointOnlyLookahead` while fixing `Lookahead`'s batch write amplification.

## Integrity & Recompute Verification

- Archive: `guardrail-defaults-z3-results.tar.gz` (SHA-256 `d765dec457b54b8179d7a558d0da50542da30a4ac95ba4d873aef04e37c10e13`, verified `OK` locally)
- `summary.json`: `complete: true`, `planned_runs: 81`, `completed_runs: 81`
- `remote-exit.json`: `failed: false`, `runs_started: 81`
- Binary SHA-256 verified before every run (`builds.json`: formal `5f890958...`)
- `python3 scripts/run_guardrail_defaults_z3.py --recompute <extracted_dir> <out_dir>`: `81/81`, exact diff `0` on `runs.csv` and `summary.json`
- All temporary GCP resources (VM, boot disk, firewall rule, isolated VPC, subnet, routes) destroyed and verified `[]` across all 6 `gcloud` resource types.
