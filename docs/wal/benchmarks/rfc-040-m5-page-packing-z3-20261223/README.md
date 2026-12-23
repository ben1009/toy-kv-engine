# RFC 040 M5: Worker-Side 4 KiB WAL Page Packing — Z3 Single-SSD 3-Arm A/B

- **Source commit**: `74f0ba5584e6aef4a9e39f7fe6b4c2cf95bd17d6` (`main` after merging PR #828)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, kernel `7.0.0-1022-gcp`, `x86_64`)
- **Matrix**: **81 formal Release runs** (`--release --no-default-features --locked`, 3 Latin-square reps × 9 cells × 3 arms) + **6 diagnostic runs** (`--release --features bench --locked`, 2 cells × 3 arms) = **87/87 completed**
- **Peak RSS measurement**: exact child `ru_maxrss` via `os.wait4(proc.pid, 0)` on every run (`peak_rss_mib = ru_maxrss / 1024`)
- **Production code changes**: None. Evaluates the merged opt-in M3c/M4 flags from PR #827 and PR #828.

## Arms

| Arm | Environment | Configuration |
| --- | --- | --- |
| `arm_a` (baseline) | `{}` (zero `TOYKV_*` env vars) | Production default (`NativeAsync`, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=0`) |
| `arm_b` | `TOYKV_WAL_V8_DEFERRED_PLACEMENT=1` | Deferred Placement (1 ticket per 4 KiB DATA page) |
| **`arm_c`** | `TOYKV_WAL_V8_DEFERRED_PLACEMENT=1`, `TOYKV_WAL_V8_PAGE_PACKING=1` | Deferred Placement + 4 KiB Worker Page Packing |

## Key Findings

1. **Massive write-amplification reduction on small point writes**:
   - `c512_point_256b`: `bytes/op` **`8,496.5 → 1,152.5 B/op` (−86.44%)**, TPS **`212.8K → 289.8K` (+36.24%)**, CPU/put **`32.15 → 26.47 µs` (−17.7%)**, **7.15 tickets/DATA page** (`128,000` ops in `17,894` DATA pages).
   - `c128_point_256b`: `bytes/op` **`8,694.7 → 1,543.1 B/op` (−82.25%)**, TPS **`178.6K → 241.3K` (+35.09%)**, CPU/put **`31.70 → 28.42 µs` (−10.3%)**.
   - `c512_point_1k`: `bytes/op` **`8,514.1 → 3,031.0 B/op` (−64.40%)**, TPS **`200.8K → 270.8K` (+34.87%)**, CPU/put **`34.03 → 27.90 µs` (−18.0%)**.
   - `c128_point_1k`: `bytes/op` **`8,688.4 → 3,448.4 B/op` (−60.31%)**, TPS **`179.2K → 204.2K` (+13.95%)**, **2.67 tickets/DATA page** (`128,000` ops in `47,946` DATA pages).
   - `rotation_c256_1k`: `bytes/op` **`8,573.5 → 3,208.8 B/op` (−62.57%)**, TPS **`203.8K → 243.6K` (+19.53%)**, CPU/put **`33.06 → 29.35 µs` (−11.2%)**.
   - `c16_point_1k`: `bytes/op` **`9,739.5 → 5,756.9 B/op` (−40.89%)**, TPS **`80.2K → 85.2K` (+6.27%)**.
   - `mixed`: `bytes/op` **`4,373.4 → 3,104.4 B/op` (−29.02%)**, TPS **`157.2K → 163.1K` (+3.75%)**.
2. **`batch64` regression is caused by Deferred Placement (`arm_b`), NOT Page Packing (`arm_c`)**:
   - `arm_a`: `1,261,093.7 KV/s` (`1,146.2 B/op`, P99.9 mean `1,908 µs`).
   - `arm_b`: `1,120,913.3 KV/s` (**−11.12% vs `arm_a`**, `1,147.9 B/op`, P99.9 mean `7,125 µs`).
   - `arm_c`: `1,109,266.3 KV/s` (**−1.04% vs `arm_b`**, −12.04% vs `arm_a`, `1,147.6 B/op`).
   - Before promoting Page Packing to production default (M6), investigate and fix the `batch64` overhead in `arm_b` (Deferred Placement) or route multi-fragment batches through the immediate path / batch-aware fast path.
3. **`c1_point_1k` (single concurrency)**: essentially unchanged (`bytes/op` +1.08%, TPS −4.47% mean / −3.82% median; no packing expected at C=1).

## Formal Release Results (3-rep means, `--no-default-features`)

| Cell | `arm_a` TPS | `arm_b` TPS (B vs A) | **`arm_c` TPS (C vs A / C vs B)** | `arm_a` B/op | `arm_b` B/op | **`arm_c` B/op (C vs A)** |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1_point_1k` | 10,172.6 | 9,900.3 (−2.68%) | **9,717.5** (−4.47% / −1.85%) | 17,000.9 | 16,955.8 | **17,184.8** (+1.08%) |
| `c16_point_1k` | 80,175.2 | 79,683.1 (−0.61%) | **85,200.1** (+6.27% / +6.92%) | 9,739.5 | 9,727.3 | **5,756.9** (**−40.89%**) |
| `c128_point_1k` | 179,175.3 | 171,412.5 (−4.33%) | **204,173.0** (+13.95% / +19.11%) | 8,688.4 | 8,737.8 | **3,448.4** (**−60.31%**) |
| `c512_point_1k` | 200,775.5 | 235,223.8 (+17.16%) | **270,795.0** (+34.87% / +15.12%) | 8,514.1 | 8,542.0 | **3,031.0** (**−64.40%**) |
| `c128_point_256b` | 178,592.5 | 172,876.9 (−3.20%) | **241,261.9** (+35.09% / +39.56%) | 8,694.7 | 8,719.3 | **1,543.1** (**−82.25%**) |
| `c512_point_256b` | 212,750.2 | 239,226.5 (+12.44%) | **289,845.6** (+36.24% / +21.16%) | 8,496.5 | 8,518.9 | **1,152.5** (**−86.44%**) |
| `batch64` | 1,261,093.7 | 1,120,913.3 (−11.12%) | **1,109,266.3** (−12.04% / −1.04%) | 1,146.2 | 1,147.9 | **1,147.6** (+0.12%) |
| `mixed` | 157,187.8 | 162,240.6 (+3.21%) | **163,075.0** (+3.75% / +0.51%) | 4,373.4 | 4,311.9 | **3,104.4** (**−29.02%**) |
| `rotation_c256_1k` | 203,778.6 | 218,515.6 (+7.23%) | **243,577.8** (+19.53% / +11.47%) | 8,573.5 | 8,576.4 | **3,208.8** (**−62.57%**) |

### Latency, CPU, NVMe Write Bandwidth, and Peak RSS (3-rep means)

| Cell | Arm | CPU µs/put | P50 µs | P99 µs | P99.9 µs (mean / median / max) | NVMe MiB/s | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1_point_1k` | A / B / **C** | 60.68 / 62.61 / **63.26** | 93.4 / 97.9 / **98.6** | 196.1 / 211.2 / **206.8** | 357/362/385 · 340/335/364 · **344/344/352** | 159.9 / 155.4 / **154.9** | 70.0 / 68.1 / **68.2** |
| `c16_point_1k` | A / B / **C** | 34.42 / 33.98 / **33.02** | 174.8 / 174.9 / **167.7** | 520.8 / 521.2 / **480.1** | 610/590/674 · 600/567/707 · **589/547/701** | 649.1 / 645.3 / **404.9** | 116.1 / 116.1 / **114.8** |
| `c128_point_1k` | A / B / **C** | 32.94 / 32.54 / **31.17** | 709.0 / 723.7 / **597.0** | 1,365.9 / 1,426.8 / **1,313.0** | 1,560/1,514/1,657 · 1,593/1,582/1,662 · **1,491/1,494/1,587** | 1,218.6 / 1,180.3 / **538.9** | 205.9 / 208.4 / **210.1** |
| `c512_point_1k` | A / B / **C** | 34.03 / 30.75 / **27.90** | 2,475.3 / 2,169.5 / **1,866.5** | 5,040.5 / 3,163.5 / **3,081.0** | 6,875/5,714/9,284 · 3,662/3,658/4,276 · **3,654/3,777/3,821** | 1,288.9 / 1,465.0 / **580.2** | 207.5 / 218.8 / **222.3** |
| `c128_point_256b` | A / B / **C** | 31.70 / 31.55 / **28.42** | 723.5 / 727.5 / **502.6** | 1,325.7 / 1,360.3 / **1,148.0** | 1,507/1,533/1,539 · 1,496/1,434/1,640 · **1,314/1,284/1,408** | 1,224.7 / 1,187.0 / **277.4** | 183.8 / 206.7 / **206.0** |
| `c512_point_256b` | A / B / **C** | 32.15 / 29.78 / **26.47** | 2,356.9 / 2,112.6 / **1,721.2** | 4,654.5 / 3,069.9 / **3,442.8** | 5,265/5,318/5,356 · 3,491/3,068/4,363 · **4,186/4,214/4,394** | 1,373.1 / 1,489.7 / **237.1** | 157.0 / 227.2 / **197.3** |
| `batch64` | A / B / **C** | 4.63 / 4.52 / **4.61** | 787.1 / 898.5 / **919.0** | 1,116.4 / 1,266.9 / **1,267.1** | 1,908/1,224/3,286 · 7,125/7,406/7,502 · **3,275/1,384/7,065** | 903.0 / 837.3 / **833.2** | 795.7 / 795.7 / **795.9** |
| `mixed` | A / B / **C** | 16.02 / 15.55 / **14.98** | 271.9 / 266.9 / **276.2** | 557.7 / 568.1 / **505.5** | 732/739/806 · 764/676/976 · **627/617/697** | 571.8 / 579.1 / **418.9** | 180.7 / 180.8 / **180.9** |
| `rotation_c256_1k` | A / B / **C** | 33.06 / 30.75 / **29.35** | 1,235.1 / 1,138.3 / **1,039.4** | 2,453.1 / 2,084.2 / **1,915.8** | 2,892/2,906/3,115 · 2,388/2,269/2,662 · **2,710/2,309/3,611** | 1,282.6 / 1,330.3 / **564.8** | 189.2 / 194.3 / **196.6** |

> **Device NVMe metric note**: `bytes_written = disk_delta["sectors_written"] * 512` is collected from device-level `/proc/diskstats` over process `wall_s` and therefore includes filesystem metadata/journal writes.

## Diagnostic Packing & SQE Metrics (`--features bench`, 128,000 ops/run)

| Cell | Arm | TPS | `bytes/op` | DATA Pages (`worker_data_buffers_completed`) | **Tickets / DATA Page** | DATA SQEs (`worker_data_sqes_submitted`) | **DATA SQE / op** | Fsync SQEs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `c128_point_1k` | `arm_a` | 177,327.0 | 8,709.7 | 128,000 | 1.000 | 21,605 | 0.1688 | 3,668 |
| `c128_point_1k` | `arm_b` | 172,511.2 | 8,752.2 | 128,000 | 1.000 | 19,701 | 0.1539 | 4,460 |
| `c128_point_1k` | **`arm_c`** | **202,329.7** | **3,481.2** | **47,946** | **2.670** | **13,883** | **0.1085** | 4,555 |
| `c512_point_256b` | `arm_a` | 207,306.4 | 8,516.1 | 128,000 | 1.000 | 16,302 | 0.1274 | 2,096 |
| `c512_point_256b` | `arm_b` | 242,905.2 | 8,537.0 | 128,000 | 1.000 | 9,525 | 0.0744 | 1,720 |
| `c512_point_256b` | **`arm_c`** | **261,134.3** | **1,492.0** | **17,894** | **7.153** | **13,250** | **0.1035** | 4,438 |

> **On-disk inspection note**: `write-perf` removes its temporary database directory on exit, so the post-run `inspect_v8_wal_dir` scan in `run_page_packing_z3.py` recorded `wal_files=0` (`flags=0`, `packed=0`, `tpp=None`). Packing efficiency above (`Tickets / DATA Page = ops / worker_data_buffers_completed`) is measured directly from the engine's `wal_io_end` counter alongside device `bytes/op`. Notice also in `c512_point_256b` that `arm_c` issued `4,438` `fsync` SQEs vs `1,720` in `arm_b`: because packed DATA drains faster from the device, durability cycles turn over more quickly, suggesting a future opportunity to tune short coalescing for packed pages.

## Integrity & Cleanup Verification

- Archive: `rfc040-m5-page-packing-z3-results.tar.gz` (SHA-256 `0171f24ee61a464da730576adc5389b2228a933819f3ad240985e2485954d146`, verified `OK` locally)
- `summary.json`: `complete: true`, `planned_runs: 87`, `completed_runs: 87`
- `remote-exit.json`: `failed: false`, `runs_started: 87`, `diagnostics_skipped_for_budget: false`, `error: null`
- `builds.json`:
  - formal binary SHA-256 `e16d1f3794476362a63c13b8fbd7bf0dd2d60ae5be11fd7378561cd5b094d0ec` (build `51.8s`)
  - diagnostic binary SHA-256 `d53d5c0f9102263716de9c21bb109f2384abbd4ce8275bed24c98f32cc808aae` (build `44.01s`)
- `python3 scripts/run_page_packing_z3.py --recompute <extracted_dir> <out_dir>`: `87/87`, exact diff `0` on `runs.csv` and `summary.json`
- All temporary GCP resources destroyed via `terraform destroy` and verified `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
