# RFC 040 M6b: Fixed-Offset CRC32 Delta Table — Z3 Single-SSD 4-Arm Formal A/B

- **Old binary (`arm_b`)**: `d8fd08ac6bbacf2fd612234519ac043ee179c8c4` (pre-PR #832, `crc32fast::Hasher::combine`)
- **New binary (`arm_a`, `arm_c`, `arm_d`)**: `8db8e6cd59bbe894edc2b4a2e2f24e7af9dbda6b` (post-PR #832, compile-time GF(2) CRC32 delta table)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, `x86_64`)
- **Matrix**: **48 formal Release runs** (`--release --no-default-features --locked`, 3 interleaved reps × 4 cells × 4 arms), `48/48` completed
- **Header-flag verification**: Every `arm_d` run reported `v8_header_flags = 1` (`WAL_V8_HEADER_FLAG_PACKED_DATA`); every `arm_a`, `arm_b`, and `arm_c` run reported `0`.

## Arms

| Arm | Binary | Environment | Configuration |
| --- | --- | --- | --- |
| `arm_a` (baseline) | `new` | `{}` (zero `TOYKV_*`) | Production default (`NativeAsync`, `W=512`, `P=4`, `PointOnlyLookahead`, `writev=16`, `drain_cap=0`) |
| `arm_b` | `old` | `TOYKV_WAL_V8_DEFERRED_PLACEMENT=1` | Old CRC combine + Deferred Placement |
| `arm_c` | `new` | `TOYKV_WAL_V8_DEFERRED_PLACEMENT=1` | New CRC delta + Deferred Placement |
| **`arm_d`** | `new` | `TOYKV_WAL_V8_DEFERRED_PLACEMENT=1`, `TOYKV_WAL_V8_PAGE_PACKING=1` | New CRC delta + Deferred Placement + 4 KiB Page Packing |

## Key Findings

1. **`batch64` clears the ≥97% acceptance target**:
   - `arm_a`: `1,273,200.7 KV/s`
   - `arm_b` (old CRC + Deferred): `1,122,665.9 KV/s` (`88.18%` of A, −11.82%)
   - `arm_c` (new CRC + Deferred): `1,230,431.6 KV/s` (`96.64%` of A, **+9.60% vs B**)
   - **`arm_d` (new CRC + Deferred + Packing)**: **`1,239,990.3 KV/s` (`97.39%` of A, −2.61% vs A, +10.45% vs B)**, `bytes/op` flat (`1,147.6` vs `1,145.6`), median P99.9 lower than baseline (`1,294.4` vs `1,601.2 µs`).
2. **CRC32 delta table boosts EVERY Deferred workload (`arm_c` vs `arm_b`)**:
   - `batch64`: **+9.60%** (`1,122.7K → 1,230.4K KV/s`)
   - `c512_point_1k` (unpacked): **+7.66%** (`242.2K → 260.7K TPS`)
   - `batch16`: **+5.81%** (`619.4K → 655.4K KV/s`)
   - `mixed`: **+0.51%** (`164.3K → 165.1K TPS`)
3. **Full stack (`arm_d` vs `arm_a`) beats baseline on 3/4 cells while cutting write amplification**:
   - `c512_point_1k`: **`270,910.6 TPS` (+32.48%)**, `bytes/op` **`3,036.0` vs `8,519.1` (−64.4%)**, CPU/put **`28.47` vs `33.88 µs` (−16.0%)**, P99 **`3,088` vs `4,803 µs` (−35.7%)**, P99.9 **`3,711` vs `5,457 µs` (−32.0%)**.
   - `mixed`: **`165,875.0 TPS` (+5.46%)**, `bytes/op` **`3,098.0` vs `4,395.4` (−29.5%)**, P99 **`488.6` vs `527.8 µs`**.
   - `batch16`: **`646,009.3 KV/s` (+3.21%)**, `bytes/op` `1,488.7` vs `1,495.5`, P99 `599.5` vs `605.9 µs`.
   - `batch64`: **`1,239,990.3 KV/s` (97.39% of baseline)**, `bytes/op` `1,147.6` vs `1,145.6`.

## Formal Release Results (3-rep means, `--no-default-features`)

| Cell | `arm_a` TPS | `arm_b` TPS (B vs A) | `arm_c` TPS (C vs A / C vs B) | **`arm_d` TPS (D vs A / % of A)** | `arm_a` → `arm_d` B/op | Flags (`A/B/C/D`) |
| --- | ---: | ---: | ---: | ---: | ---: | :---: |
| `batch16` | 625,913.5 | 619,416.6 (−1.04%) | 655,409.6 (+4.71% / +5.81%) | **646,009.3** (+3.21% / **103.21%**) | 1,495.5 → 1,488.7 | `0/0/0/1` |
| `batch64` | 1,273,200.7 | 1,122,665.9 (−11.82%) | 1,230,431.6 (−3.36% / +9.60%) | **1,239,990.3** (−2.61% / **97.39%**) | 1,145.6 → 1,147.6 | `0/0/0/1` |
| `mixed` | 157,280.5 | 164,263.0 (+4.44%) | 165,102.8 (+4.97% / +0.51%) | **165,875.0** (+5.46% / **105.46%**) | 4,395.4 → **3,098.0** | `0/0/0/1` |
| `c512_point_1k` | 204,492.6 | 242,173.0 (+18.43%) | 260,722.1 (+27.50% / +7.66%) | **270,910.6** (+32.48% / **132.48%**) | 8,519.1 → **3,036.0** | `0/0/0/1` |

### Latency, CPU, Device-Level NVMe Write Bandwidth, and Peak RSS (3-rep means)

| Cell | Arm | CPU µs/put | P50 µs | P99 µs | P99.9 µs (mean / median / max) | Device NVMe MiB/s | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch16` | A / B / C / **D** | 6.13 / 5.95 / 5.88 / **5.94** | 390.7 / 389.3 / 368.4 / **377.1** | 605.9 / 637.5 / 599.2 / **599.5** | 676/680/703 · 801/769/895 · 685/646/766 · **679/685/688** | 648.3 / 642.9 / 668.5 / **662.3** | 334.6 / 334.9 / 334.9 / **334.7** |
| `batch64` | A / B / C / **D** | 4.60 / 4.51 / 4.52 / **4.49** | 776.9 / 904.0 / 814.7 / **808.6** | 1,112.8 / 1,261.6 / 1,182.6 / **1,182.0** | 1,960/1,601/3,028 · 3,159/1,406/6,683 · 2,975/1,295/6,356 · **3,090/1,294/6,685** | 911.7 / 845.4 / 906.1 / **921.3** | 795.9 / 795.8 / 795.9 / **795.8** |
| `mixed` | A / B / C / **D** | 16.20 / 15.61 / 15.68 / **14.94** | 270.5 / 263.5 / 263.4 / **268.2** | 527.8 / 525.5 / 527.8 / **488.6** | 797/715/1,006 · 713/693/807 · 783/701/971 · **759/700/925** | 574.5 / 592.1 / 590.7 / **423.5** | 180.7 / 180.8 / 180.7 / **180.8** |
| `c512_point_1k` | A / B / C / **D** | 33.88 / 30.52 / 29.68 / **28.47** | 2,451.7 / 2,103.1 / 1,951.0 / **1,861.5** | 4,803.3 / 3,251.7 / 2,843.0 / **3,088.2** | 5,457/5,426/5,571 · 4,118/4,081/4,636 · 3,436/3,390/3,839 · **3,711/3,707/3,781** | 1,318.7 / 1,487.8 / 1,592.9 / **584.5** | 206.9 / 221.6 / 222.8 / **224.5** |

> **Device NVMe metric note**: `device_nvme_mib_per_s` and `bytes_per_op` are derived from device-level `/proc/diskstats` (`sectors_written * 512`) over process `wall_s`, so they include filesystem metadata/journal writes.

## Integrity & Cleanup Verification

- Archive: `rfc040-m6b-crc-delta-z3-results.tar.gz` (SHA-256 `518ef20bbe65279930f0d095611f143e493a65f0c22c8d7daffaad59f506f6b3`, verified `OK` locally). Both the archive and the extracted per-run `runs/<run_id>/{run-metadata.json,result.json}` files are retained locally outside this git repository (omitted from git due to size).
- `summary.json`: `complete: true`, `planned_runs: 48`, `completed_runs: 48`
- `remote-exit.json`: `failed: false`, `runs_started: 48`, `error: null`
- `builds.json`:
  - `old` binary SHA-256 `347cc36087acbca7df9ce4a6438f7f0c7eea0eab4f27744f8ee680c714b3d72c` (build `51.67s`)
  - `new` binary SHA-256 `d5abbea0eb00a4b3a7de02c55dd2a3d4638e7313e0eb86f2b1ec92e651647694` (build `34.3s`)
- `python3 scripts/run_m6b_crc_delta_z3.py --recompute <extracted_dir> <out_dir>`: `48/48`, exact diff `0` on `runs.csv` and `summary.json` (requires the retained local archive above; repository files alone do not include `runs/`).
- All 5 temporary GCP resources destroyed via `terraform destroy` and verified `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
