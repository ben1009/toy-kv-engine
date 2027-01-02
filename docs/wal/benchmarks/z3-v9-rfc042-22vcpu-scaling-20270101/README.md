# RFC 042 Z3 22-vCPU 3-SSD V9 Hardware Scaling, Tokio Sweep & 180 s Sustained Benchmark

Same-host, uninstrumented Release (`--no-default-features`) follow-up to PR #1002 on **`z3-highmem-22-highlssd`** (`us-east1-b`, 22 vCPUs = 11 physical cores, **3 independent NVMe Local SSDs** `ext4 rw,noatime`). This host is the largest Z3 shape permitted under the active Free Trial quota (`CPUS-PER-VM-FAMILY (Z3) = 24 vCPU`, `CPUS_ALL_REGIONS = 28 vCPU`; `z3-highmem-32-highlssd` is quota-blocked).

- **Same-host 16-vCPU controls:**
  - `C16_4L2W_T10_ssd1` (`16 vCPU`, `4L2W`, `T=10`, archive on `ssd1`) — 2-SSD anchor matching PR #1002's `293k` baseline.
  - `C16_4L2W_T10_ssd2` (`16 vCPU`, `4L2W`, `T=10`, archive on `ssd2`) — isolates 3rd-SSD archive offloading at 16 vCPUs.
- **22-vCPU full-host sweep (`archive=ssd2`):** `4L2W` / `4L4W` × `T=10 / 16 / 20` (6 arms).
- **Matrix (49 total runs, 0 spool overflows):**
  - Phase 1 `hotpath_2s`: 8 arms × 3 cyclic-balanced rounds = **24 runs** (`0 s + 2 s`, `compaction=none`; **short-window, no-compaction write-path diagnostic**, uninstrumented Release, distinct from `AGENTS.md`'s profiled `Hotpath` mode, and **not** a sustained or production throughput score).
  - Phase 2 `full_45s`: 8 arms × 3 cyclic-balanced rounds = **24 runs** (`3 s + 45 s`, `compaction=leveled`).
  - Phase 3 `sustained_180s`: **1 run** (`3 s + 180 s`, `compaction=leveled`, 1 Hz backlog CSV) automatically selecting the best 22-vCPU `full_45s` arm (`F22_4L2W_T10`).

Production defaults (`PitrWriterFormat::V8`, `wal_v8_lane_count = 1`) remain **unchanged**.

## Executive Verdict: Did Scaling Up Break 400k Sustained TPS?

**NO — peak `full_45s` reached `333,405 TPS` (`+14.21%` vs `16 vCPU` 2-SSD control), and `180 s` sustained reached `307,889 TPS` — using only `58.6%` / `59.6%` of 22 SMT vCPUs (11 physical cores).**

1. **Adding CPU headroom beyond 16 vCPUs at fixed `T=10` *helps* materially:**
   - Offloading archive to `ssd2` alone at 16 vCPUs added **`+0.96%`** on the `hotpath_2s` write-path diagnostic (`401,118 -> 404,973 TPS`) and **`+2.72%`** on `full_45s` (`291,916 -> 299,849 TPS`, P99 `8.14 -> 7.69 ms`).
   - Expanding `16 -> 22 vCPUs` at `4L2W, T=10, ssd2` added another **`+2.94%`** on `hotpath_2s` (`404,973 -> 416,888 TPS`) and **`+11.19%`** on `full_45s` (`299,849 -> 333,405 TPS`, P99 `7.69 -> 7.05 ms`), giving **`+14.21%`** total `full_45s` gain over the 16-vCPU 2-SSD baseline.
   - At `F22_4L2W_T10`, `full_45s` Est. busy vCPU-equivalents reached `~12.9 / 22` (`58.6%` of 22 SMT vCPUs across 11 physical cores; aggregate vCPU% alone does not establish physical-core headroom) while `ssd0` / `ssd1` / `ssd2` averaged `74.7%` / `68.4%` / `9.9%` utilization over 45 s. Low mean SSD utilization does not exclude short-window or localized I/O saturation spikes (e.g., during flush, compaction, or rotation bursts).
2. **Increasing Tokio workers (`T=10 -> 16 -> 20`) *hurts* throughput sharply:**
   - `F22_4L2W` `hotpath_2s` (diagnostic): **`416,888` (`T=10`)** -> `402,970` (`T=16`, `−3.3%`) -> **`330,446` (`T=20`, `−20.7%`)**; Est. `tokio` CPU/op jumped **`+81.9%`** (`20.39 -> 28.81 -> 37.09 us/op`).
   - `F22_4L2W` `full_45s`: **`333,405` (`T=10`)** -> `302,035` (`T=16`, `−9.4%`) -> **`286,047` (`T=20`, `−14.2%`)**; Est. `tokio` CPU/op jumped **`+46.2%`** (`27.08 -> 35.48 -> 39.58 us/op`).
   - `F22_4L4W` showed the same downward trend (`289,846 -> 271,567 -> 261,242 TPS` on `full_45s`) and trailed `F22_4L2W` at every tested `T` (`−8.7%` to `−13.1%` on `full_45s`).
3. **At `308k TPS` sustained (`180 s`), `archive_max_concurrency=2` slowly falls behind:**
   - `sustained_180s_F22_4L2W_T10` delivered **`307,889 TPS`** (`55.42M` ops), `P99 = 8.33 ms`, and archived **26 generations / 104 segments / `90.04 GiB`** WAL (`~512 MiB/s`).
   - Although the instantaneous end-of-run `v9_backlog_slope_mib_s` read `−28.56 MiB/s` (post-generation-completion dip), the **1 Hz OLS slope** across all 181 samples in [`sustained_180s_backlog.csv`](sustained_180s_backlog.csv) is **positive** (`archive_lag_bytes`: **`+29.00` / `+21.63` / `+28.44 MiB/s`**; `sealed_unarchived_wal_bytes`: **`+28.39` / `+19.10` / `+25.77 MiB/s`** over `0–180 s` / `60–180 s` / `120–180 s`), with spool peaking at **`13,219.5 MiB` (`64.55%` of `20 GiB`)** and ending at **`10,615.8 MiB`**. At `t = 180 s`, remaining spool headroom against the `20,480 MiB` (`20 GiB`) limit is **`7,260.5 MiB` (`7.09 GiB`)** from peak and **`9,864.2 MiB` (`9.63 GiB`)** from end; under linear extrapolation at the observed `+21.63–29.00 MiB/s` lag growth rate, remaining headroom would exhaust in **`~4–7.5` additional minutes** (`~7–10.5` minutes total from start) without higher archive throughput/concurrency.

**Conclusion:** On this **22-vCPU, 3-SSD host** and tested durations (`full_45s` across 8 arms; `sustained_180s` for `F22_4L2W_T10` only), V9 did not break 400k sustained TPS, scaling efficiency diminished (`+11.19%` for `16 -> 22` vCPUs vs `+42.4%` for `8 -> 16` vCPUs in PR #1002), and adding Tokio workers (`T=10 -> 20`) or WAL workers (`4L2W -> 4L4W`) reduced throughput. Moreover, `F22_4L2W_T10`'s `307,889 TPS` over 180 s is **not** yet a proven long-term steady-state rate because archive backlog grew steadily throughout the window. These results do not rule out higher throughput on larger hosts, but they indicate that **profiling and reducing foreground `tokio` overhead** (before scaling to larger machines) and **recovering V9 archive throughput headroom above `~512 MiB/s`** (e.g., testing `archive_max_concurrency = 2/3/4` over 180 s) are the highest-leverage next steps.

## Environment & Provenance

- **Base commit:** `a31b4c58e8ceca9e238b430ba98041f9a7dc9157` (`main`, post-PR #1001 & #1002; **native `wal_format_version == 9` verified on all 49/49 runs**)
- **Benchmark patch:** [`v9-22vcpu-cli.patch`](v9-22vcpu-cli.patch) (executed SHA-256 `4966f446eda3be222d07b7016670ae93a0e3a2f4713a6cd7f9da5e34aed1ab7e` used for all 49 archived runs in `z3-v9-22vcpu-scale.tgz`, ported from PR #1002's hardened patch onto `a31b4c58` and dropping hunks already merged by PR #1001; post-review hardened patch SHA-256 `a89a83c23660b9b79b54010be6709e64e88a6fafc174b3b89294a7b8a503fbb9`, moving `cpu_window_end`/`counters_end` capture ahead of backlog sampler teardown and removing a verified-empty `--pitr-repository` directory before bootstrap — all historical result artifacts remain unaltered)
- **Verified raw archive:** [`z3-v9-22vcpu-scale.tgz`](z3-v9-22vcpu-scale.tgz) ([`z3-v9-22vcpu-scale.tgz.sha256`](z3-v9-22vcpu-scale.tgz.sha256): `f54db74d1aae641e800be9a5c1dbd42a482f8d425d8dfcf6a1fce3353fb60f42`)
- **Machine:** `z3-highmem-22-highlssd` (`us-east1-b`), `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 22 vCPUs, kernel `7.0.0-1022-gcp`, build compiler `rustc 1.102.0-nightly (75a3786af 2026-11-30)` from `builds.json` (host default outside checkout: `rustc 1.101.0 (4fe83d837 2026-12-22)`)
- **Physical core topology (`thread_siblings_list`):** `[[0,11], [1,12], [2,13], [3,14], [4,15], [5,16], [6,17], [7,18], [8,19], [9,20], [10,21]]`
  - `16 vCPU`: `[0..7, 11..18]` (8 physical cores)
  - `22 vCPU`: `[0..21]` (11 physical cores)
  - All 49/49 runs verified `/proc/<pid>/status` `Cpus_allowed_list` matched the exact pinned set.
- **Storage:** 3 independent NVMe Local SSDs formatted `ext4 rw,noatime` (`/dev/nvme0n1` `st_dev=66311` at `/mnt/ssd0`, `/dev/nvme2n1` `st_dev=66309` at `/mnt/ssd1`, `/dev/nvme3n1` `st_dev=66310` at `/mnt/ssd2`; DB + even lanes `0,2` on `ssd0`, odd lanes `1,3` on `ssd1`, archive repo on `ssd1` or `ssd2`).
- **Upfront 3-SSD `fio` baseline** ([`fio_summary.json`](fio_summary.json), `PASSED`, bw diff `1.52%`):
  - `ssd0`: `1,261.82 MiB/s`, `80,756.4 IOPS`, `fdatasync_mean = 17.30 us` (`p99 = 120.32 us`)
  - `ssd1`: `1,246.60 MiB/s`, `79,782.5 IOPS`, `fdatasync_mean = 17.63 us` (`p99 = 124.42 us`)
  - `ssd2`: `1,242.58 MiB/s`, `79,524.9 IOPS`, `fdatasync_mean = 16.01 us` (`p99 = 108.03 us`)
- **Fixed workload parameters (matching PR #1002):** V9, `TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=2`, H4 off (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=0`), `P=4`, `C=1024`, `W/lane=256`, `1 KiB` values, `1 GiB`/lane segment, `2 GiB` target SST, `memtable_limit=8`, `20 GiB` spool.
- **Measurement-window note:** Total `CPU (us/op)` (`process_cpu_us_per_op`) is computed by `write-perf` over the full measurement window (`getrusage` divided by full `ops`). Thread-group `us/op` (`worker`, `tokio`, `v9_arch`, `bg_lsm`, `other`), `Busy %`, and SSD `Read`/`Write` + `Device WA` are **interior-window rate estimates** sampled inside a sub-window to exclude warmup/drain edges (`hotpath_2s`: `1.501–1.564 s`, mean `1.523 s` of `2 s`; `full_45s`: `44.003–44.130 s`, mean `44.061 s` of `45 s`; `sustained_180s`: `179.032 s` of `180 s`) and normalized by full-window `TPS`. Columns using this sub-window estimate are marked `Est.` below.

## Phase 1: `hotpath_2s` Write-Path Diagnostic (0 s + 2 s, `compaction=none`, 3-round mean)

> Note: `hotpath_2s` is a short-window, no-compaction **write-path diagnostic** (uninstrumented Release, distinct from `AGENTS.md`'s profiled `Hotpath` mode). Do **not** cite these rates as sustained or production-pipeline throughput scores; evaluate sustained throughput on `full_45s` and `sustained_180s` below.

| Arm | vCPU | Config | Arch | TPS | CPU (`us/op`) | Est. Busy `%` | P50 (`ms`) | P99 (`ms`) | P99.9 (`ms`) | Max (`ms`) | Est. `worker` (`us/op`) | Est. `tokio` (`us/op`) | Est. `other` (`us/op`) | Est. Write (`MiB/s`) | Est. Device WA |
|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `C16_4L2W_T10_ssd1` | 16 | `4L2W`, `T=10` | `ssd1` | 401,118 | 26.47 | 66.4% | 2.46 | 4.42 | 5.14 | 6.16 | 4.50 | 21.13 | 0.56 | 1,503.1 | 3.76 |
| `C16_4L2W_T10_ssd2` | 16 | `4L2W`, `T=10` | `ssd2` | 404,973 | 26.28 | 66.5% | 2.44 | 4.40 | 5.15 | 6.71 | 4.45 | 21.01 | 0.60 | 1,506.3 | 3.73 |
| **`F22_4L2W_T10`** | **22** | **`4L2W`, `T=10`** | **`ssd2`** | **416,888** | **25.50** | **48.3%** | 2.37 | **4.31** | **5.00** | 6.47 | **4.32** | **20.39** | **0.48** | 1,557.5 | 3.75 |
| `F22_4L2W_T16` | 22 | `4L2W`, `T=16` | `ssd2` | 402,970 | 34.47 | 63.1% | **2.36** | 5.33 | 6.70 | 9.33 | 4.54 | 28.81 | 0.51 | 1,541.1 | 3.84 |
| `F22_4L2W_T20` | 22 | `4L2W`, `T=20` | `ssd2` | 330,446 | 43.68 | 65.3% | 2.85 | 7.03 | 8.76 | 11.73 | 5.29 | 37.09 | 0.73 | 1,358.7 | 4.14 |
| `F22_4L4W_T10` | 22 | `4L4W`, `T=10` | `ssd2` | 400,261 | 29.26 | 53.1% | 2.46 | 4.50 | 6.23 | 7.79 | 6.77 | 21.23 | 0.72 | 1,778.3 | 4.46 |
| `F22_4L4W_T16` | 22 | `4L4W`, `T=16` | `ssd2` | 362,652 | 40.29 | 66.2% | 2.69 | 5.36 | 7.08 | 10.45 | 8.01 | 30.58 | 0.90 | 1,677.6 | 4.64 |
| `F22_4L4W_T20` | 22 | `4L4W`, `T=20` | `ssd2` | 336,105 | 44.37 | 67.6% | 2.92 | 5.70 | 7.37 | 9.63 | 8.22 | 34.44 | 0.96 | 1,555.9 | 4.65 |

- Ratios: `ssd2 / ssd1 @ 16 vCPU = 1.0096x`, `F22_4L2W_T10 / C16_ssd1 = 1.0393x`, `F22_4L2W_T10 / C16_ssd2 = 1.0294x`, `4L4W / 4L2W @ T=10/16/20 = 0.9601x / 0.8999x / 1.0171x`.

## Phase 2: `full_45s` (3 s + 45 s, `compaction=leveled`, 3-round mean)

| Arm | vCPU | Config | Arch | TPS | CPU (`us/op`) | Est. Busy `%` | P50 (`ms`) | P99 (`ms`) | P99.9 (`ms`) | Max (`ms`) | Est. `worker` (`us/op`) | Est. `tokio` (`us/op`) | Est. `v9_arch` (`us/op`) | Est. `bg_lsm` (`us/op`) | Est. `other` (`us/op`) | Est. Read / Write (`MiB/s`) | Est. Device WA | Est. SSD0/1/2 Util `%` |
|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `C16_4L2W_T10_ssd1` | 16 | `4L2W`, `T=10` | `ssd1` | 291,916 | 41.16 | 75.2% | 3.09 | 8.14 | **25.41** | 104.44 | 5.23 | 28.38 | 5.53 | 1.02 | 0.48 | 498.3 / 1,918.3 | 6.59 | `67.0 / 67.9 / 0.0` |
| `C16_4L2W_T10_ssd2` | 16 | `4L2W`, `T=10` | `ssd2` | 299,849 | 40.69 | 76.3% | 3.04 | 7.69 | 26.27 | 123.72 | 5.17 | 28.13 | 5.45 | 0.99 | 0.49 | 503.2 / 1,956.9 | 6.55 | `67.3 / 63.0 / 9.6` |
| **`F22_4L2W_T10`** | **22** | **`4L2W`, `T=10`** | **`ssd2`** | **333,405** | **38.64** | **58.6%** | **2.74** | **7.05** | 48.74 | 124.91 | **4.83** | **27.08** | **4.87** | 1.00 | **0.48** | 518.0 / 2,211.3 | 6.66 | `74.7 / 68.4 / 9.9` |
| `F22_4L2W_T16` | 22 | `4L2W`, `T=16` | `ssd2` | 302,035 | 48.02 | 65.9% | 2.87 | 8.38 | 52.62 | 148.02 | 5.14 | 35.48 | 5.36 | 1.00 | 0.53 | 502.8 / 2,062.3 | 6.85 | `69.7 / 63.2 / 9.6` |
| `F22_4L2W_T20` | 22 | `4L2W`, `T=20` | `ssd2` | 286,047 | 52.67 | 68.5% | 3.19 | 8.57 | 26.83 | **75.81** | 5.50 | 39.58 | 5.55 | **0.96** | 0.61 | 496.7 / 1,946.0 | 6.83 | `68.2 / 63.6 / 9.5` |
| `F22_4L4W_T10` | 22 | `4L4W`, `T=10` | `ssd2` | 289,846 | 46.13 | 61.1% | 3.00 | 8.31 | 57.38 | 113.70 | 8.00 | 30.04 | 5.63 | 1.28 | 0.61 | 523.8 / 2,260.3 | 7.83 | `83.7 / 78.0 / 10.1` |
| `F22_4L4W_T16` | 22 | `4L4W`, `T=16` | `ssd2` | 271,567 | 54.15 | 66.8% | 3.27 | 8.73 | 53.49 | 110.31 | 8.65 | 36.77 | 5.92 | 1.16 | 0.70 | 511.3 / 2,125.6 | 7.85 | `82.0 / 77.1 / 9.8` |
| `F22_4L4W_T20` | 22 | `4L4W`, `T=20` | `ssd2` | 261,242 | 56.94 | 67.6% | 3.44 | 9.12 | 48.67 | 117.60 | 8.75 | 39.35 | 6.07 | 1.12 | 0.71 | 506.8 / 2,063.5 | 7.93 | `80.4 / 76.1 / 9.7` |

- Ratios: `ssd2 / ssd1 @ 16 vCPU = 1.0272x`, `F22_4L2W_T10 / C16_ssd1 = 1.1421x`, `F22_4L2W_T10 / C16_ssd2 = 1.1119x`, `4L4W / 4L2W @ T=10/16/20 = 0.8694x / 0.8991x / 0.9133x`.

## Phase 3: `sustained_180s` (`F22_4L2W_T10`, `archive=ssd2`, 1 Hz backlog)

| Metric | Value |
|---|---|
| `ops` / `ops_per_sec` | `55,420,247` / **`307,888.62 TPS`** |
| `CPU (us/op)` / Est. Busy `%` | `42.551` / `59.57%` (`~13.1 / 22` vCPU-equivalents across 11 physical cores) |
| `P50` / `P99` / `P99.9` / `Max` (`ms`) | `2.86` / **`8.33`** / `68.02` / `197.79` |
| Est. `worker` / `tokio` / `v9_arch` / `bg_lsm` / `other` (`us/op`) | `4.96` / `29.90` / `5.29` / `1.51` / `0.48` |
| Est. Read / Write (`MiB/s`) / Est. Device WA | `517.23` / `2,174.97` / `7.088` |
| Est. SSD0 / SSD1 / SSD2 Util `%` | `74.09%` / `64.58%` / `10.00%` |
| Archived gens / segs / WAL | `26` gens / `104` segs / **`90.04 GiB`** (`~512 MiB/s`) |
| `pending_generations` (min / max / end) | `0` / `3` / `2` |
| `archive_lag_bytes` (min / max / end) | `2,321.9` / `13,198.9` / `10,600.3 MiB` |
| `source_spool_bytes` peak / end | **`13,219.5 MiB` (`64.55%` of `20 GiB`)** / `10,615.8 MiB` |
| 1 Hz OLS backlog slope (`0–180 s` / `60–180 s` / `120–180 s`) | **`+29.00` / `+21.63` / `+28.44 MiB/s`** (positive growth) |
| 1 Hz OLS `sealed_unarchived` slope (`0–180 s` / `60–180 s` / `120–180 s`) | **`+28.39` / `+19.10` / `+25.77 MiB/s`** (positive growth) |
| Instantaneous `v9_backlog_slope_mib_s` at close | `−28.56 MiB/s` (post-completion dip; not representative of steady trend) |

**30-second backlog progression (`sustained_180s_backlog.csv`, 181 samples):**

| Window | Mean Lag (`MiB`) | Max Pending Gens | Archived WAL at End (`GiB`) |
|---|---:|---:|---:|
| `[0, 30) s` | 6,635.2 | 2 | 13.96 |
| `[30, 60) s` | 8,380.4 | 2 | 27.80 |
| `[60, 90) s` | 9,400.4 | 3 | 41.61 |
| `[90, 120) s` | 9,828.6 | 3 | 58.86 |
| `[120, 150) s` | 10,335.3 | 3 | 72.64 |
| `[150, 180) s` | 11,475.1 | 3 | 90.04 |

## Key Observations

1. **Foreground `tokio` scaling overhead dominates on this host, but exact attribution is still pending:** Adding Tokio threads from `T=10 -> 16 -> 20` on 22 vCPUs monotonically **decreased** TPS and spiked Est. `tokio` CPU/op by `+46.2%` (`full_45s`) to `+81.9%` (`hotpath_2s` diagnostic). The exact split across candidate mechanisms (MVCC sequencer lock, Resource Ledger lock, atomics/spinning, MemTable insertion, BLAKE3 hashing, and cross-core wakeups/scheduling) has **not** yet been directly attributed and requires dedicated instrumented profiling. Similarly, 45 s mean SSD utilization does not rule out short-window or localized I/O saturation spikes.
2. **Extra unallocated cores still helped at `T=10`:** Moving from `16` to `22` vCPUs with `T=10` fixed boosted `full_45s` by `+11.19%` (`299.8k -> 333.4k TPS`) and lowered `worker`/`tokio`/`v9_arch` CPU/op simultaneously (`5.17 -> 4.83`, `28.13 -> 27.08`, `5.45 -> 4.87 us/op`), consistent with reduced OS/thread scheduling interference between Tokio workers and background threads.
3. **`4L4W` trailed `4L2W` across all tested `T` values (`10/16/20`) on `full_45s`:** `4L4W` raised Est. `worker` CPU/op by `+59–68%` and Est. Device WA by `~1.0–1.2` (`7.83–7.93` vs `6.66–6.85`). Smaller per-worker batching / I/O fragmentation remains a hypothesis to verify with instrumented WAL counters.
4. **Archive concurrency `2` saturates near `~512 MiB/s`:** Whereas PR #1000 (`263k TPS`) held a flat/negative lag slope, `308k TPS` (`~90.04 GiB / 180 s` archived) leaves a steady **`+22–28 MiB/s`** positive backlog slope.

## Artifacts

- [`summary.json`](summary.json), [`remote-exit.json`](remote-exit.json), [`host-metadata.json`](host-metadata.json), [`fio_summary.json`](fio_summary.json), [`builds.json`](builds.json), [`plan.json`](plan.json)
- [`runs.csv`](runs.csv), [`thread_telemetry.csv`](thread_telemetry.csv), [`sustained_180s_backlog.csv`](sustained_180s_backlog.csv)
- [`run_z3_v9_22vcpu_scale.py`](run_z3_v9_22vcpu_scale.py), [`split_ssds_3.sh`](split_ssds_3.sh), [`v9-22vcpu-cli.patch`](v9-22vcpu-cli.patch)
- [`z3-v9-22vcpu-scale.tgz`](z3-v9-22vcpu-scale.tgz), [`z3-v9-22vcpu-scale.tgz.sha256`](z3-v9-22vcpu-scale.tgz.sha256)
