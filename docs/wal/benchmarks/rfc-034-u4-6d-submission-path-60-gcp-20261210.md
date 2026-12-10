# RFC 034 U4.6d: Producer → Worker Submission Path — 60-Run GCP A/B Report (2026-12-10)

- **PR**: #674 (`perf/rfc-034-u4-6d-submission-path`)
- **Base Commit (`main`)**: `d77262b24b6fd6f035ab05d020ac1a862c4e98d9` (`write-perf` `--features bench` SHA-256 `81013dad3e4b207db97b6616fdea14a610c8d725826e0a6df85ee36f4fffb44b`)
- **Head Commit (frozen)**: `6776dba0d00d328fdb56c9a2f164f122d67fc109` (`write-perf` `--features bench` SHA-256 `96d06323227c8eb92578d03be6d066d9cb65f0b10bd6cac441312cf94fbc2ed0`)
- **Local Result Archive**: `u46d-ab-60.tar.gz` (SHA-256 `ec8b8e524ef10dfb03f03f2413ee824a3652240a16c35f67e257863c3f635aaa`, verified `OK`)
- **Verification**: `qual` (`complete: true`, `2/2` runs, `remote-exit.json`: `failed: false`, `runs_started: 2`), `ab-60` (`complete: true`, `60/60` runs, `remote-exit.json`: `failed: false`, `runs_started: 60`), `diag-s64` (`complete: true`, `12/12` runs, `remote-exit.json`: `failed: false`, `runs_started: 12`); all 74 runs `exit_code=0`, `wal_io_stable=true`. All temporary GCP resources (VM, temporary SSH firewall rule, and isolated Terraform VPC/subnet/route) were deleted and verified absent.

---

## 1. Environment & SSD Qualification Gate

- **Instance**: GCP `c4-standard-16-lssd`, 16 vCPUs, Ubuntu 24.04 LTS (`ubuntu-2404-noble-amd64-v20261205`), 50 GB Hyperdisk Balanced boot disk
- **Storage**: 2 × 375 GiB Local NVMe SSDs in RAID0 (`/dev/md0`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stride=128,stripe-width=256`)
- **Observed I/O Configuration (all 74 runs)**: `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `wal_io_stable=true`

### SSD Qualification Gate (`Segment` Base, Unprofiled, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` | Gate |
| --- | ---: | ---: | ---: | --- | --- |
| `qual-w16` | 47,916.6 | 53.27 | 11,645 | `true` | **PASS** (≥ 45,000) |
| `qual-w32` | 68,201.5 | 68.78 | 9,232 | `true` | **PASS** (≥ 58,000) |

---

## 2. 60-Run Main A/B Matrix (All Heavy Diagnostics OFF)

5 counterbalanced repetitions × 3 workloads (`w8-point`, `w16-point`, `w32-point`) × 4 arms = **60 runs** (`--bench wal_concurrent`, `num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`):

- **`arm_a_segment_base`**: `Segment` driver (`TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`), Base binary (`d77262b2`)
- **`arm_b_segment_head`**: `Segment` driver (`TOYKV_BENCH_V8_SEGMENT_DURABILITY_DRIVER=1`), Head binary (`6776dba0`)
- **`arm_c_short_base`**: `worker_local` + `short` + `event_driven` (5 μs) + `io_uring`, Base binary (`d77262b2`)
- **`arm_d_short_head`**: `worker_local` + `short` + `event_driven` (5 μs) + `io_uring`, Head binary (`6776dba0`)

### 5-Repetition Arm Medians & Paired-Run Median Deltas

| Workload | Driver | Arm | Throughput (puts/s) | CPU/put (μs) | P95 (ms) | P99 (ms) | Syncs | Paired Med TP Δ (Wins) | Paired Med CPU Δ (Wins) | Paired Med P95 Δ | Paired Med P99 Δ |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Segment` | `Base` | 34,187.3 | 46.91 | 0.414 | 0.712 | 13,027 | — | — | — | — |
| `w8-point` | `Segment` | `Head` | 33,181.0 | **46.52** | 0.428 | 0.755 | 12,999 | -1.80% (0/5) | **-0.89%** (4/5) | +9.52% | +10.64% |
| `w8-point` | `Short` | `Base` | 32,363.2 | 38.16 | 0.511 | 0.896 | 24,335 | — | — | — | — |
| `w8-point` | `Short` | `Head` | **32,863.0** | **37.87** | **0.502** | **0.866** | 24,138 | **+2.87%** (4/5) | **-0.59%** (4/5) | **-2.00%** | **-5.99%** |
| `w16-point` | `Segment` | `Base` | 54,370.0 | 54.44 | 0.577 | 0.764 | 11,913 | — | — | — | — |
| `w16-point` | `Segment` | `Head` | **55,662.9** | **54.27** | **0.559** | **0.757** | 11,846 | **+2.72%** (4/5) | -0.04% (3/5) | **-4.42%** | **-3.27%** |
| `w16-point` | `Short` | `Base` | 54,453.0 | 45.98 | 0.657 | 0.893 | 14,851 | — | — | — | — |
| `w16-point` | `Short` | `Head` | 52,962.3 | 46.01 | 0.678 | 0.908 | 14,752 | -2.45% (2/5) | +0.43% (2/5) | +1.90% | +1.08% |
| `w32-point` | `Segment` | `Base` | 67,239.1 | 69.90 | 0.927 | 1.230 | 9,322 | — | — | — | — |
| `w32-point` | `Segment` | `Head` | 67,086.2 | **69.81** | **0.921** | 1.241 | 9,196 | **+1.12%** (4/5) | **-0.51%** (4/5) | **-1.20%** | +1.39% |
| `w32-point` | `Short` | `Base` | 68,615.2 | 61.44 | 0.978 | 1.258 | 11,490 | — | — | — | — |
| `w32-point` | `Short` | `Head` | 68,348.6 | 61.71 | 1.005 | 1.293 | 11,386 | -0.32% (2/5) | +0.39% (1/5) | +2.93% | +3.91% |

> **Per-repetition breakdown (`w8-point` `Segment` and `w16-point` `Short`, all raw runs retained)**:
>
> | Workload / Driver | Rep | Base TP (puts/s) | Head TP (puts/s) | TP Δ | Base CPU (μs) | Head CPU (μs) | CPU Δ | Base P99 (ms) | Head P99 (ms) | P99 Δ |
> | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
> | `w8-point` `Segment` | 1 | 33,198.2 | 32,188.8 | -3.04% | 47.48 | 46.97 | -1.07% | 0.737 | 0.838 | +13.74% |
> | `w8-point` `Segment` | 2 | 33,744.7 | 33,135.9 | -1.80% | 47.48 | 45.99 | -3.12% | 0.738 | 0.755 | +2.38% |
> | `w8-point` `Segment` | 3 | 34,623.2 | 34,133.6 | -1.41% | 46.91 | 47.00 | +0.20% | 0.708 | 0.706 | -0.31% |
> | `w8-point` `Segment` | 4 | 34,562.0 | 33,181.0 | -4.00% | 46.68 | 46.52 | -0.34% | 0.712 | 0.788 | +10.64% |
> | `w8-point` `Segment` | 5 | 34,187.3 | 34,113.5 | -0.22% | 46.76 | 46.35 | -0.89% | 0.642 | 0.725 | +12.92% |
> | `w16-point` `Short` | 1 | 50,889.3 | 52,962.3 | +4.07% | 45.56 | 46.01 | +0.97% | 0.995 | 0.892 | -10.35% |
> | `w16-point` `Short` | 2 | 53,123.9 | 51,822.0 | -2.45% | 46.52 | 45.37 | -2.46% | 0.971 | 0.940 | -3.13% |
> | `w16-point` `Short` | 3 | 54,453.0 | 55,366.8 | +1.68% | 46.61 | 45.58 | -2.19% | 0.863 | 0.872 | +1.08% |
> | `w16-point` `Short` | 4 | 55,600.6 | 52,897.3 | -4.86% | 45.98 | 47.00 | +2.22% | 0.893 | 0.908 | +1.61% |
> | `w16-point` `Short` | 5 | 54,962.9 | 53,436.0 | -2.78% | 45.85 | 46.05 | +0.43% | 0.870 | 0.929 | +6.83% |

---

## 3. Low-Frequency Diagnostic Check (`diag-s64`, `Short`, `sample_every=64`, 12 Runs)

> **Note**: Diagnostic runs (`--wal-cpu-attribution-sample-every 64 --mutex-lock-sample-every 64`) are for mechanism/contention attribution only and must not be reported as unprofiled throughput scores. Values below are 2-repetition means per 100,000 puts.

### Lock Contention (`mutex_lock_diagnostics`)

| Workload | Arm | `v8_data_submission` Contended | `v8_data_submission` Wait (ms) | `v8_data_submission` Hold (ms) | `mvcc_sequencer` Wait (ms) | `mvcc_sequencer` Hold (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Base` | 3,365 | 271.38 | 135.62 | 441.92 | 467.33 |
| `w8-point` | `Head` | **1,730** (-48.6%) | **14.30** (-94.7%) | **75.33** (-44.5%) | 220.81 | 396.69 |
| `w16-point` | `Base` | 7,152 | 658.34 | 164.52 | 1,845.96 | 673.56 |
| `w16-point` | `Head` | **2,641** (-63.1%) | **23.98** (-96.4%) | **79.77** (-51.5%) | 1,925.24 | 836.91 |
| `w32-point` | `Base` | 9,570 | 786.96 | 203.06 | 12,439.18 | 984.53 |
| `w32-point` | `Head` | **3,743** (-60.9%) | **30.51** (-96.1%) | **86.42** (-57.4%) | 12,224.85 | 989.15 |

### Producer CPU Attribution (`wal_cpu_attribution`, Mean μs/put)

| Workload | Arm | `v8_frames_ready_submit` CPU (μs) | `v8_frames_ready_submit` Wall (μs) | `frame_finish` CPU (μs) | `sequencer_wait` Wall (μs) | `sequencer_hold` CPU (μs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Base` | 6.37 | 9.11 | 10.70 | 3.24 | 7.00 |
| `w8-point` | `Head` | **6.21** | **8.93** | **10.60** | 3.20 | 7.33 |
| `w16-point` | `Base` | 5.51 | 11.47 | 10.37 | 19.64 | 8.95 |
| `w16-point` | `Head` | **5.22** | **9.75** | **10.09** | 23.26 | 9.43 |
| `w32-point` | `Base` | 4.73 | 12.34 | 9.97 | 122.24 | 11.77 |
| `w32-point` | `Head` | **4.37** | **10.51** | **9.71** | 125.75 | 12.05 |

---

## 4. Decision & Next Steps

1. **Mechanism validated**: Moving `ensure_extent_prepared_through` out of `self.submission.lock()`, skipping non-packing `frames_ready.notify_all()`, eliminating intermediate `Vec` allocations, and removing `GroupPermit::drop` mutex acquisition on `GroupSlots` cut `v8_data_submission` lock hold by **44–57%** and lock wait by **95–96%** across 8, 16, and 32 writers, while reducing `v8_frames_ready_submit` wall time at 16 and 32 writers (`11.47 → 9.75 μs`, `12.34 → 10.51 μs`).
2. **End-to-end target gap**: The ≥3% Point16 CPU/put and Point32 throughput targets were not met in `ab-60`, and `w8-point` `Segment` regressed (`-1.80%` throughput, `0/5` wins, `+10.64%` P99). In `diag-s64`, `mvcc_sequencer` serialization (`1.9 s` and `12.2 s` cumulative wait per 100k puts) is the observed primary remaining bottleneck (not yet proven as the sole causal reason for the end-to-end result).
3. **Next**: Run a targeted 4-arm ablation (`Base`, `V8 Submission only`, `GroupPermit atomic only`, `Full #674`) on `w8-point` `Segment` and `w16-point` `Short` plus V7 Point/Batch regression before deciding what to merge from #674, and shift the next optimization focus (U4.6e) to reducing work inside `mvcc_sequencer`.
