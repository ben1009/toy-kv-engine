# RFC 042 Z3 22-vCPU 3-SSD V9 Experiment B: Archive Concurrency Sweep (`C = 2 / 3 / 4`, 180 s)

Same-host, uninstrumented Release (`--no-default-features`) Experiment B follow-up to PR #1004 on **`z3-highmem-22-highlssd`** (`us-east1-b`, 22 SMT vCPUs across 11 physical cores, **3 independent NVMe Local SSDs** `ext4 rw,noatime`).

- **Fixed workload (matching PR #1004 `sustained_180s_F22_4L2W_T10`):** `22 vCPU`, `4L2W` (`W/lane=256`, `W_total=1024`), `T=10`, `P=4`, `C=1024`, `1 KiB` values, `1 GiB`/lane segment, `2 GiB` target SST, `memtable_limit=8`, `20 GiB` spool, `compaction=leveled`, `H4 off` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=0`), `archive_disk=ssd2`, `3 s` warmup + `180 s` measure, `latency_sample_every=32`, `quiet_s=2.0`.
- **Arms (3) × 2 counterbalanced rounds = 6 runs** (all `6/6` passed, `0` spool overflows, native `wal_format_version == 9`):
  - `C2`: `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=2` (`r1_C2`, `r2_C2`)
  - `C3`: `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=3` (`r1_C3`, `r2_C3`)
  - `C4`: `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=4` (`r1_C4`, `r2_C4`)
  - Round order: `(C2, C3, C4)`, `(C4, C3, C2)`.
- Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count = 1`) remain **unchanged**.

## Executive Summary

**All three archive concurrency settings (`C = 2 / 3 / 4`) kept up over 180 s on this host with negative `archive_lag_bytes` OLS slopes and `<= 45.2%` spool peak.**

| Arm | `C` | Mean TPS | `P50` (`ms`) | `P99` (`ms`) | `P99.9` (`ms`) | Max (`ms`) | CPU (`us/op`) | Est. `v9_arch` (`us/op`) | Archived (`GiB`) | Spool Peak `%` | `lag` OLS `0–180 / 60–180 / 120–180` (`MiB/s`) | `sealed` OLS `0–180 / 60–180 / 120–180` (`MiB/s`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`C2`** | **2** | **`302,782`** | 2.92 | **`8.33`** | **`66.89`** | **`134.05`** | 43.24 | **`5.39`** | 93.39 | 45.19% | `−1.64 / −11.38 / −0.17` | `−1.61 / −12.07 / −0.03` |
| **`C3`** | **3** | `300,253` | 2.93 | `8.46` | `67.36` | `202.54` | 43.16 | `5.51` | **`93.69`** | 44.55% | **`−9.30 / −10.65 / −0.40`** | **`−8.64 / −9.57 / +0.38`** |
| `C4` | 4 | `299,000` | **`2.90`** | `8.59` | `68.42` | `393.74` | **`43.14`** | `5.61` | 93.52 | **`43.99%`** | `−2.02 / −2.08 / −0.41` | `−0.53 / −0.09 / +5.88` |

### Steady-Window Archive Headroom (`t ∈ [30, 180] s`, 151 samples/run)

Full-window negative OLS slopes alone do **not** establish which concurrency has the largest headroom. Measuring the fraction of steady-window samples with zero pending generations (`pending_generations == 0`) and mean `sealed_unarchived_wal_bytes` separates the three settings clearly:

| Arm | `C` | Zero-Pending Share R1 / R2 (`30–180 s`) | Mean `sealed_unarchived_wal_bytes` R1 / R2 (`MiB`) | Mean (`MiB`) |
|---|---:|---:|---:|---:|
| `C2` | 2 | `0.00%` / `0.00%` | `5,158.7` / `5,144.7` | `5,151.7` |
| `C3` | 3 | `3.97%` / `2.65%` | `3,770.1` / `3,974.8` | `3,872.4` |
| **`C4`** | **4** | **`42.38%` / `42.38%`** | **`2,043.2` / `2,068.6`** | **`2,055.9`** |

- **`C2`** runs essentially saturated (`0%` zero-pending samples), consistent with PR #1004 falling behind near the `308k TPS` tipping point.
- **`C4`** clearly has the **largest** archive headroom (`42.38%` zero-pending, `2,055.9 MiB` mean frozen unarchived WAL), though Round 2 hit an unattributed `629.3 ms` max latency spike.
- **`C3`** improves headroom over `C2` with `<1%` foreground throughput loss (`−0.84%`) and no `C4`-style latency spike.

### Key Takeaways & Choice for Experiment A

1. **Higher concurrency tightens queue depth at modest CPU/tail cost:**
   - Moving `C2 -> C3 -> C4` lowers peak `archive_lag_bytes` from `9,057–9,237 MiB` (`C2`) -> `8,482–8,669 MiB` (`C3`) -> `5,783–5,861 MiB` (`C4`), cuts `pending_generations` max from `2` (`C2`/`C3`) to `1` (`C4`), and cuts end-of-run `oldest_unarchived_generation_age_ms` from `4.18–5.37 s` (`C2`) -> `3.44–4.07 s` (`C3`) -> `2.24–2.48 s` (`C4`).
   - Meanwhile, Est. `v9_archive` CPU/op rises slightly (`5.39 -> 5.51 -> 5.61 us/op`), mean TPS dips slightly (`302,782 -> 300,253 -> 299,000`, `−0.84%` for `C3`, `−1.26%` for `C4`), `P99` edges up (`8.33 -> 8.46 -> 8.59 ms`), and `C4` shows a `629.3 ms` max latency spike in Round 2 (vs `125–143 ms` for `C2`, `141–264 ms` for `C3`).
2. **Comparison to PR #1004's single `C2` 180 s run:**
   - In PR #1004, `sustained_180s_F22_4L2W_T10` (`C=2`) ran slightly faster (`307,889 TPS`) while archiving less (`90.04 GiB`, `~512 MiB/s`, `agg_read = 517.2 MiB/s`), leaving a positive `lag` OLS slope (`+29.00 MiB/s`) and `64.55%` spool peak.
   - In Experiment B on a fresh `z3-highmem-22-highlssd` host (post-PR #1005 `compaction_lock` fix), `C2` ran at `302,782 TPS` and sustained `93.39 GiB / 180 s` (`~531 MiB/s`, `agg_read = 541.3 MiB/s`) with negative `0–180 s` and `60–180 s` slopes — showing PR #1004 was operating near the `C2` tipping point.
3. **Recommended baseline for Experiment A (foreground CPU attribution):**
   - **`C=3`** is selected as the Experiment A baseline because it improves steady-window headroom over `C2` (`3.97%/2.65%` zero-pending vs `0%`; `3,872 MiB` vs `5,152 MiB` mean frozen unarchived WAL) with `<1%` throughput loss (`−0.84%`, `300.3k` vs `302.8k TPS`), `P99 = 8.46 ms`, and without `C4`'s unattributed `629.3 ms` Round 2 max spike. Note that `C3` does **not** have the largest archive headroom (`C4` does), and full-window negative OLS slopes alone cannot prove maximum headroom; if future foreground optimizations reach `400k TPS`, archive capacity must be re-verified.

*Caveat:* All observations are scoped to this single 22-vCPU, 3-SSD host and 180 s window durations; `180 s` steady runs do not guarantee multi-hour saturation margins, and `agg_read`/`agg_write`/`Device WA` are interior-window estimates (`179.00–179.05 s`, `99.44–99.47%` of `180 s`). Also note `C3`/`C4` observed `worker_threads_max = 12` (vs `8` for `C2`).

## Per-Run Results ([`runs.csv`](runs.csv))

| `run_id` | `C` | TPS | `P50` (`ms`) | `P99` (`ms`) | `P99.9` (`ms`) | Max (`ms`) | CPU (`us/op`) | Est. Busy `%` (`22` vCPU-eq.) | Archived (`GiB` / gens) | Lag Max (`MiB`) | Spool Peak `%` | Pending Gens (max/end) | `oldest_gen_age_ms` | `lag` OLS `0–180 / 60–180 / 120–180` | `sealed` OLS `0–180 / 60–180 / 120–180` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| `r1_C2` | 2 | 302,350 | 2.92 | 8.30 | 65.89 | 142.81 | 43.28 | 59.50% | 93.31 / 27 | 9,057.2 | 44.83% | 2 / 1 | 5,372.7 | `−0.68 / −9.36 / +2.82` | `−0.80 / −10.10 / +1.07` |
| `r1_C3` | 3 | 299,538 | 2.93 | 8.06 | 70.20 | 263.75 | 43.26 | 58.93% | 93.78 / 27 | 8,481.7 | 44.13% | 2 / 1 | 3,437.2 | `−9.01 / −8.68 / −5.72` | `−8.51 / −7.28 / −3.60` |
| `r1_C4` | 4 | 297,924 | 2.91 | 8.41 | 70.15 | 158.15 | 43.28 | 58.61% | 93.36 / 27 | 5,783.2 | 43.73% | 1 / 1 | 2,483.6 | `−1.03 / −1.54 / +0.35` | `−0.51 / −0.68 / +8.43` |
| `r2_C4` | 4 | 300,075 | 2.88 | 8.76 | 66.69 | 629.33 | 43.00 | 58.65% | 93.67 / 27 | 5,861.4 | 43.99% | 1 / 1 | 2,238.9 | `−3.00 / −2.62 / −1.16` | `−0.55 / +0.50 / +3.33` |
| `r2_C3` | 3 | 300,968 | 2.92 | 8.87 | 64.51 | 141.33 | 43.06 | 58.94% | 93.61 / 27 | 8,668.9 | 44.55% | 2 / 1 | 4,067.9 | `−9.58 / −12.62 / +4.93` | `−8.77 / −11.86 / +4.35` |
| `r2_C2` | 2 | 303,213 | 2.91 | 8.36 | 67.88 | 125.28 | 43.20 | 59.56% | 93.46 / 27 | 9,237.0 | 45.19% | 2 / 1 | 4,175.7 | `−2.59 / −13.40 / −3.16` | `−2.41 / −14.03 / −1.13` |

## Environment & Provenance

- **Base commit:** `04a7a95b46e7a127514be984962f425e93cea1d9` (`main`, post-PR #1003, #1004, #1005)
- **Runner post-run updates:** Archived copy of `run_z3_v9_expb_archive_conc.py` includes a minor local variable rename (to satisfy `typos`), post-review exclusive SSD lock hardening (`LOCK_SH -> LOCK_EX` in `acquire_ssd_exclusive_lock()`, preventing concurrent benchmark runners from overlapping on `~/bench-work/repo-main`, CPUs, or SSDs), and final backlog endpoint timestamp coverage validation (`compute_backlog_stats(..., expected_measure_secs=measure_s)` failing if missing, empty, or ending more than `1.0 s` before `measure_secs`). All 6 archived runs already contain `181` samples ending at `180.001 s`; all historical result artifacts in `z3-v9-expb-archive-conc.tgz` remain unaltered.
- **Benchmark patch:** [`v9-22vcpu-cli.patch`](v9-22vcpu-cli.patch) (SHA-256 `a89a83c23660b9b79b54010be6709e64e88a6fafc174b3b89294a7b8a503fbb9`)
- **Verified raw archive:** [`z3-v9-expb-archive-conc.tgz`](z3-v9-expb-archive-conc.tgz) ([`z3-v9-expb-archive-conc.tgz.sha256`](z3-v9-expb-archive-conc.tgz.sha256): `aecbe02a41c15b33647482cea9f0acbc22e3caef7cd56d035f7f9465b8a0334f`)
- **Machine:** `z3-highmem-22-highlssd` (`us-east1-b`), `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 22 vCPUs (11 physical cores with SMT), kernel `7.0.0-1022-gcp`, build compiler `rustc 1.102.0-nightly (75a3786af 2026-11-30)` from [`builds.json`](builds.json) (host default outside checkout: `rustc 1.101.0 (4fe83d837 2026-12-22)`)
- **Storage:** 3 independent NVMe Local SSDs formatted `ext4 rw,noatime` (`/dev/nvme1n1` `st_dev=66311` at `/mnt/ssd0`, `/dev/nvme2n1` `st_dev=66309` at `/mnt/ssd1`, `/dev/nvme3n1` `st_dev=66310` at `/mnt/ssd2`; DB + even lanes `0,2` on `ssd0`, odd lanes `1,3` on `ssd1`, archive repo on `ssd2`).
- **Upfront 3-SSD `fio` baseline** ([`fio_summary.json`](fio_summary.json), `PASSED`, bw diff `3.49%`):
  - `ssd0`: `1,266.71 MiB/s`, `81,069.6 IOPS`, `fdatasync_mean = 19.04 us` (`p99 = 130.56 us`)
  - `ssd1`: `1,273.47 MiB/s`, `81,501.9 IOPS`, `fdatasync_mean = 17.61 us` (`p99 = 117.25 us`)
  - `ssd2`: `1,312.54 MiB/s`, `84,002.6 IOPS`, `fdatasync_mean = 15.90 us` (`p99 = 120.32 us`)

## Artifacts

- [`summary.json`](summary.json), [`remote-exit.json`](remote-exit.json), [`host-metadata.json`](host-metadata.json), [`fio_summary.json`](fio_summary.json), [`builds.json`](builds.json), [`plan.json`](plan.json)
- [`runs.csv`](runs.csv), [`thread_telemetry.csv`](thread_telemetry.csv)
- 1 Hz backlog CSVs: [`backlog_r1_C2.csv`](backlog_r1_C2.csv), [`backlog_r1_C3.csv`](backlog_r1_C3.csv), [`backlog_r1_C4.csv`](backlog_r1_C4.csv), [`backlog_r2_C4.csv`](backlog_r2_C4.csv), [`backlog_r2_C3.csv`](backlog_r2_C3.csv), [`backlog_r2_C2.csv`](backlog_r2_C2.csv)
- [`run_z3_v9_expb_archive_conc.py`](run_z3_v9_expb_archive_conc.py), [`split_ssds_3.sh`](split_ssds_3.sh), [`v9-22vcpu-cli.patch`](v9-22vcpu-cli.patch)
- [`z3-v9-expb-archive-conc.tgz`](z3-v9-expb-archive-conc.tgz), [`z3-v9-expb-archive-conc.tgz.sha256`](z3-v9-expb-archive-conc.tgz.sha256)
