# RFC 034 U4.6c: Ready Submit Critical-Section Reduction — 104-Run GCP Confirmation & Regression Report (2026-12-10)

- **PR**: #673 (`perf/rfc-034-u4-6c-ready-submit`)
- **Base Commit (`main`)**: `3f93938abcea592809c7f681afdedc9cba7b7650` (`write-perf` `--features bench` SHA-256 `2788b25c9568c4518ac18c0872fa90413dd35df955e1158c630475707a2a300c`)
- **Head Commit (frozen)**: `1901a22e5cf5a937ca7ba83d526c6bb6e4bd6d49` (`write-perf` `--features bench` SHA-256 `288dc90305f4276fb01a178fd0c28109a5513e26167bb91e60624d0c75120fa4`)
- **Local Result Archive**: `u46c-reg-104.tar.gz` (SHA-256 `751b26b621a59ca7deb0f64d02cbe13bbc0d6fbe2df0de4a4fc5f6b56d56e11e`, verified `OK`)
- **Verification**: `ab-104` (`complete: true`, `104/104` runs, `remote-exit.json`: `failed: false`, `runs_started: 104`), `qual` (`2/2` runs); all runs `exit_code=0`, `wal_io_stable=true`. All temporary GCP resources (VM, temporary SSH firewall rule, and isolated Terraform VPC/subnet/route) were deleted and verified absent (`CLEANUP_INVENTORY_EMPTY`).

---

## 1. Environment & SSD Qualification Gate

- **Instance**: GCP `c4-standard-16-lssd` (`walbench-u46c-reg`), 16 vCPUs, Ubuntu 24.04 LTS (`ubuntu-2404-lts-amd64`), 50 GB Hyperdisk Balanced boot disk
- **Storage**: 2 × 375 GiB Local NVMe SSDs in RAID0 (`/dev/md127`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stripe=256`)
- **Observed I/O Configuration (all runs)**: `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `wal_io_stable=true`

### SSD Qualification Gate (`Segment` Base, Unprofiled, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` | Gate |
| --- | ---: | ---: | ---: | --- | --- |
| `qual-w16` | 45,447.9 | 54.46 | 11,556 | `true` | **PASS** (≥ 45,000) |
| `qual-w32` | 62,921.7 | 71.61 | 9,179 | `true` | **PASS** (≥ 58,000) |

> **Host baseline note**: This ephemeral VM passed the qualification gate with lower raw SSD throughput than the prior 40-run host (`45,447.9` vs `54,726.9 puts/s` on `qual-w16`). All Base-vs-Head comparisons below are strictly same-VM paired deltas.

---

## 2. 104-Run Confirmation & Regression Matrix (All Diagnostics OFF)

4 counterbalanced arms per repetition (`arm_a_segment_base`, `arm_b_segment_head`, `arm_c_short_base`, `arm_d_short_head`), `num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`:

- **Confirmation (3 reps × 4 arms = 12 runs each)**: `w8-point`, `w16-point`
- **Regression (5 reps × 4 arms = 20 runs each)**: `w1-point`, `w32-point`, `w16-batch16`, `w10-mixed_p8_b2`

### Arm Medians & Paired-Run Median Deltas

| Workload (Reps) | Driver | Base TP (puts/s) | Head TP (puts/s) | Paired TP Δ (Wins) | Base CPU (μs) | Head CPU (μs) | Paired CPU Δ (Wins) | Base P95 (ms) | Head P95 (ms) | Base P99 (ms) | Head P99 (ms) | Paired P99 Δ |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` (3) | `Segment` | 31,552.7 | 30,790.5 | -0.24% (1/3) | 47.27 | **46.46** | **-3.60%** (3/3) | 0.548 | 0.512 | 0.847 | 0.803 | +5.76% |
| `w8-point` (3) | `Short` | 29,532.1 | 29,512.4 | +0.90% (2/3) | 38.20 | **37.94** | **-1.51%** (3/3) | 0.574 | 0.655 | 0.890 | 1.009 | +13.38% |
| `w16-point` (3) | `Segment` | 52,642.5 | **54,389.7** | **+1.70%** (2/3) | 55.09 | **53.12** | **-2.31%** (3/3) | 0.603 | 0.571 | 0.828 | **0.787** | **-0.70%** |
| `w16-point` (3) | `Short` | 49,891.5 | 49,895.0 | +0.07% (2/3) | 47.12 | **45.29** | **-2.71%** (3/3) | 0.714 | 0.733 | 0.990 | 0.997 | +0.69% |
| `w1-point` (5) | `Segment` | 6,667.7 | 6,651.0 | -0.25% (2/5) | 77.81 | 78.18 | +0.20% (2/5) | 0.244 | 0.247 | 0.662 | **0.632** | **-3.68%** |
| `w1-point` (5) | `Short` | 6,023.7 | **6,144.7** | **+2.82%** (5/5) | 71.95 | **70.23** | **-2.28%** (5/5) | 0.345 | 0.347 | 0.717 | **0.677** | **-5.60%** |
| `w32-point` (5) | `Segment` | 64,552.4 | **66,739.8** | **+3.38%** (5/5) | 71.80 | **70.19** | **-2.24%** (5/5) | 0.944 | 0.918 | 1.284 | **1.190** | **-6.66%** |
| `w32-point` (5) | `Short` | 65,777.9 | **67,150.4** | **+1.72%** (5/5) | 63.33 | **61.91** | **-2.04%** (5/5) | 0.999 | 0.980 | 1.292 | **1.256** | **-3.72%** |
| `w16-batch16` (5) | `Segment` | 401,202.2 | **415,357.0** | **+2.31%** (4/5) | 7.48 | **7.42** | **-0.82%** (4/5) | 0.919 | 0.919 | 1.306 | **1.252** | +12.77% |
| `w16-batch16` (5) | `Short` | 440,707.7 | **446,303.9** | **+2.95%** (3/5) | 6.66 | **6.65** | **-0.39%** (3/5) | 0.815 | 0.865 | 1.062 | **1.060** | **-6.52%** |
| `w10-mixed_p8_b2` (5) | `Segment` | 97,130.1 | 96,477.1 | -1.05% (2/5) | 15.69 | 15.47 | -0.35% (3/5) | 0.692 | 0.674 | 0.975 | **0.887** | **-10.42%** |
| `w10-mixed_p8_b2` (5) | `Short` | 88,754.4 | **92,898.9** | **+3.42%** (5/5) | 13.77 | **13.48** | **-1.78%** (5/5) | 0.876 | 0.860 | 1.101 | **1.092** | **-6.78%** |

> **Latency variance notes**:
> - On `w16-batch16` `Segment`, the arm median P99 improved (`1.306 → 1.252 ms`), while the paired median P99 delta was `+12.77%` due to pair-level variance (e.g., rep 3 Base `2.553 ms` vs Head `1.006 ms`, and rep 5 Base `1.653 ms` vs Head `1.954 ms`).
> - On the 3-rep `w8-point` `Short` confirmation on this slower SSD host, throughput (`+0.90%`, `2/3` wins) and CPU/put (`-1.51%`, `3/3` wins) held, while P99 increased `+13.38%` (`0.890 → 1.009 ms`).

---

## 3. Conclusions

1. **CPU/put reduction is preserved after `1901a22e` (`in_flight_detached_slack_releases` guard)**: `w8-point` (`-3.60%` / `-1.51%`, `3/3` wins), `w16-point` (`-2.31%` / `-2.71%`, `3/3` wins), `w32-point` (`-2.24%` / `-2.04%`, `5/5` wins), and `w1-point Short` (`-2.28%`, `5/5` wins) all showed consistent CPU/put improvements.
2. **High-concurrency `w32-point` improved across every metric**: `Segment` gained **+3.38% TP / -2.24% CPU / -6.66% P99** (`5/5` wins) and `Short` gained **+1.72% TP / -2.04% CPU / -3.72% P99** (`5/5` wins). No observed end-to-end performance regression at 32 writers (lock contention was not directly sampled with diagnostics OFF).
3. **Batch/Mixed guardrails & tail-latency caveats**: Throughput and CPU showed no material regression overall (`w16-batch16` `+2.31%` / `+2.95%` TP, `w10-mixed_p8_b2` `Short` **+3.42% TP / -1.78% CPU / -6.78% P99** with `5/5` wins). Remaining tail-latency/throughput caveats to record: `w16-batch16` `Segment` paired P99 `+12.77%` (despite improved arm median `1.306 → 1.252 ms`), `w10-mixed_p8_b2` `Segment` `-1.05%` TP (with `-10.42%` P99), and `w8-point` `Short` P99 regression across both rounds (`+2.03%` in 40-run, `+13.38%` in 104-run) as a follow-up watch item.
