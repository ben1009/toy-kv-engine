# RFC 034 U4.6c: Ready Submit Critical-Section Reduction — 40-Run GCP A/B Report (2026-12-09)

- **PR**: #673 (`perf/rfc-034-u4-6c-ready-submit`)
- **Base Commit (`main`)**: `3f93938abcea592809c7f681afdedc9cba7b7650` (`write-perf` `--features bench` SHA-256 `2788b25c9568c4518ac18c0872fa90413dd35df955e1158c630475707a2a300c`)
- **Head Commit (frozen)**: `76f275c6c12d4ea3ac6b1a5f9e2f5aac1d1ef34d` (`write-perf` `--features bench` SHA-256 `247ffb181f23acadc51f224c3a65839c0f5370666b15593a6335f22fbc079b23`)
- **Local Result Archive**: `u46c-ab-40.tar.gz` (SHA-256 `e6fc13e17a99de11a92465fd1a32b7f0bba36a9cd021173048f1aa87edde4958`, verified `OK`)
- **Verification**: `ab-40` (`complete: true`, `40/40` runs, `remote-exit.json`: `failed: false`, `runs_started: 40`), `diag-s64` (`complete: true`, `8/8` runs, `remote-exit.json`: `failed: false`, `runs_started: 8`), `qual` (`2/2` runs); all runs `exit_code=0`, `wal_io_stable=true`. All temporary GCP resources (VM, temporary SSH firewall rule, and isolated Terraform VPC/subnet/route) were deleted and verified absent (`CLEANUP_INVENTORY_EMPTY`).

---

## 1. Environment & SSD Qualification Gate

- **Instance**: GCP `c4-standard-16-lssd` (`walbench-u46c-ab`), 16 vCPUs, Ubuntu 24.04 LTS (`ubuntu-2404-lts-amd64`), 50 GB Hyperdisk Balanced boot disk
- **Storage**: 2 × 375 GiB Local NVMe SSDs in RAID0 (`/dev/md127`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stripe=256`)
- **Observed I/O Configuration (all runs)**: `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `wal_io_stable=true`

### SSD Qualification Gate (`Segment` Base, Unprofiled, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` | Gate |
| --- | ---: | ---: | ---: | --- | --- |
| `qual-w16` | 54,726.9 | 56.28 | 11,918 | `true` | **PASS** (≥ 45,000) |
| `qual-w32` | 65,058.8 | 71.34 | 9,291 | `true` | **PASS** (≥ 58,000) |

---

## 2. 40-Run Main A/B Matrix (All Heavy Diagnostics OFF)

5 counterbalanced repetitions × 2 workloads (`w8-point`, `w16-point`) × 4 arms = **40 runs** (`num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`):

- **`arm_a_segment_base`**: `Segment` driver, Base binary (`3f93938a`)
- **`arm_b_segment_head`**: `Segment` driver, Head binary (`76f275c6`)
- **`arm_c_short_base`**: `worker_local` + `short` + `event_driven` (5 μs) + `io_uring`, Base binary (`3f93938a`)
- **`arm_d_short_head`**: `worker_local` + `short` + `event_driven` (5 μs) + `io_uring`, Head binary (`76f275c6`)

### 5-Repetition Arm Medians & Paired-Run Median Deltas

| Workload | Driver | Arm | Throughput (puts/s) | CPU/put (μs) | P95 (ms) | P99 (ms) | Syncs | Paired Med TP Δ (Wins) | Paired Med CPU Δ (Wins) | Paired Med P95 Δ | Paired Med P99 Δ |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `Segment` | `Base` | 34,876.6 | 48.67 | 0.377 | 0.641 | 13,014 | — | — | — | — |
| `w8-point` | `Segment` | `Head` | **35,449.7** | **47.84** | 0.368 | 0.632 | 13,001 | **+2.37%** (5/5) | **-2.20%** (5/5) | -2.10% | **-1.05%** |
| `w8-point` | `Short` | `Base` | 35,894.3 | 39.09 | 0.428 | 0.762 | 24,578 | — | — | — | — |
| `w8-point` | `Short` | `Head` | 35,780.7 | **38.89** | 0.421 | 0.775 | 24,494 | -0.32% (2/5) | **-1.04%** (4/5) | -1.77% | +2.03% |
| `w16-point` | `Segment` | `Base` | 54,548.8 | 55.64 | 0.576 | 0.782 | 11,929 | — | — | — | — |
| `w16-point` | `Segment` | `Head` | **55,847.7** | **54.02** | 0.573 | 0.761 | 11,856 | **+2.10%** (5/5) | **-2.91%** (5/5) | -1.90% | **-1.57%** |
| `w16-point` | `Short` | `Base` | 54,145.9 | 47.73 | 0.667 | 0.871 | 14,995 | — | — | — | — |
| `w16-point` | `Short` | `Head` | **55,698.9** | **46.68** | 0.644 | 0.851 | 14,956 | **+2.13%** (4/5) | **-2.50%** (5/5) | -2.57% | **-1.19%** |

> **Per-repetition breakdown (`w8-point` `Short`, all raw runs retained)**:
>
> | Rep | Base TP (puts/s) | Head TP (puts/s) | TP Δ | Base CPU (μs) | Head CPU (μs) | CPU Δ | Base P99 (ms) | Head P99 (ms) | P99 Δ |
> | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
> | 1 | 35,894.3 | 35,780.7 | -0.32% | 39.09 | 38.89 | -0.50% | 0.773 | 0.747 | -3.39% |
> | 2 | 36,259.4 | 35,820.4 | -1.21% | 38.80 | 38.95 | +0.38% | 0.751 | 0.779 | +3.70% |
> | 3 | 36,340.6 | 36,804.6 | +1.28% | 39.25 | 38.48 | -1.94% | 0.762 | 0.775 | +1.69% |
> | 4 | 35,549.1 | 35,756.9 | +0.58% | 38.92 | 38.52 | -1.04% | 0.759 | 0.775 | +2.03% |
> | 5 | 35,178.0 | 29,926.5 | -14.93% | 39.40 | 38.91 | -1.26% | 0.792 | 1.550 | +95.82% |
>
> While repetition 5 is a clear outlier (`29,926.5 puts/s`, `1.550 ms` P99), repetitions 1–2 were also slightly negative (`-0.32%`, `-1.21%`), so repetition 5 alone does not explain the `2/5` throughput win rate or paired median delta.

---

## 3. Low-Frequency Diagnostic Check (`diag-s64`, `Short`, `sample_every=64`, 8 Runs)

> **Note**: Diagnostic runs (`--wal-cpu-attribution-sample-every 64 --mutex-lock-sample-every 64`) are for attribution only and must not be reported as unprofiled throughput scores.

2 counterbalanced repetitions × 2 workloads (`w8-point`, `w16-point`) × 2 arms (`arm_c_short_base`, `arm_d_short_head`):

### Producer & Submit Sub-Stages (μs/put, 2-Rep Means)

| Stage | `w8` Base (CPU / Wall) | `w8` Head (CPU / Wall) | `w16` Base (CPU / Wall) | `w16` Head (CPU / Wall) | `w16` Delta (CPU / Wall) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `sequencer_wait` | 1.41 / 3.50 | 1.44 / 3.78 | 3.62 / 24.12 | 3.49 / 24.91 | -3.6% / +3.3% |
| `sequencer_hold` | 7.84 / 8.07 | 7.63 / 7.94 | 10.45 / 11.49 | 9.40 / 10.44 | -10.0% / -9.1% |
| `frame_finish` | 11.83 / 15.20 | **10.88 / 13.26** | 11.49 / 18.81 | **10.41 / 16.38** | **-9.4% / -12.9%** |
| — `v8_frames_ready_submit` | 7.23 / 10.57 | **6.31 / 8.66** | 6.41 / 13.67 | **5.44 / 11.37** | **-15.1% / -16.8%** |
| **`producer_total`** | 25.65 / 31.53 | **24.51 / 29.72** | 31.60 / 60.66 | **29.33 / 58.00** | **-7.2% / -4.4%** |

### Data Submit Sub-Stages (μs/put CPU, 2-Rep Means of `data_submit_samples`)

| Sub-stage | `w8` Base | `w8` Head | `w16` Base | `w16` Head | `w16` Delta |
| --- | ---: | ---: | ---: | ---: | ---: |
| `submission_lock_hold` | 6.16 | **3.65** | 6.82 | **4.18** | **-38.7%** |
| `submission_lock_wait` | 0.41 | 0.37 | 0.62 | 0.56 | -9.7% |
| `extent_ensure` | 0.43 | **0.24** | 0.50 | **0.26** | **-48.0%** |
| `credit_consume` | 0.81 | **0.48** | 0.93 | **0.55** | **-40.9%** |
| `extent_request` | 0.35 | **0.28** | 0.47 | **0.36** | **-23.4%** |
| `worker_signal` | 0.97 | 0.98 | 0.83 | 0.79 | -4.8% |
| `group_build` | 0.46 | 0.46 | 0.55 | 0.54 | -1.8% |
| `channel_send` | 0.58 | 0.58 | 0.61 | 0.59 | -3.3% |

### Mutex Diagnostics (2-Rep Means per 100,000 Puts)

| Lock | `w8` Base (Acq / Wait ms / Hold ms) | `w8` Head (Acq / Wait ms / Hold ms) | `w16` Base (Acq / Wait ms / Hold ms) | `w16` Head (Acq / Wait ms / Hold ms) | `w16` Acq Δ |
| --- | ---: | ---: | ---: | ---: | ---: |
| `v8_extent_preparation` | 94,265 / 5.94 / 293.51 | **488** / **0.03** / 343.05 | 86,905 / 52.38 / 332.37 | **450** / **0.05** / 323.82 | **-99.5%** |
| `v8_extent_state` | 513,068 / 40.09 / 474.09 | **216,575** / **14.88** / 339.20 | 504,896 / 57.64 / 328.11 | **217,518** / **18.58** / 253.29 | **-56.9%** |
| `reservation_owner` | 124,540 / 15.61 / 76.33 | **8,288** / 16.32 / **7.48** | 114,612 / 23.03 / 111.00 | **7,638** / **3.08** / **7.51** | **-93.3%** |
| `resource_ledger` | 124,051 / 8.91 / 27.66 | **7,800** / **0.41** / **2.94** | 114,162 / 9.52 / 50.76 | **7,188** / **0.48** / **2.63** | **-93.7%** |
| `reservation_owner_admission` | 100,000 / 8.47 / 124.04 | 100,000 / 7.51 / 104.82 | 100,000 / 41.71 / 136.71 | 100,000 / **16.08** / 138.52 | 0.0% |
| `mvcc_sequencer` | 100,000 / 236.21 / 444.99 | 100,000 / 468.21 / 405.07 | 100,000 / 2,472.05 / 723.16 | 100,000 / 2,133.79 / 717.81 | 0.0% |
| `v8_data_submission` *(new)* | — | 100,000 / 297.33 / 166.51 | — | 100,000 / 531.85 / 177.35 | — |

> **Diagnostic scope caveats**:
> - `reservation_owner` (`-93.3%`) and `resource_ledger` (`-93.7%`) reflect only those specific instrumented lock categories (covering slack-release call sites), not total acquisitions across all Owner/Ledger categories (`reservation_owner_admission`, `reservation_owner_retire`, `resource_ledger_admission`, and `resource_ledger_retire` are tracked separately).
> - `v8_data_submission` was newly instrumented in Head with no corresponding Base baseline, so `531.85 ms` at `w16-point` documents current Head contention only rather than a Base-vs-Head change; moreover, sampled cumulative wait time is lock-wait wall time, not directly eliminable CPU time.

---

## 4. Conclusions

1. **Ready-submit lock work dropped sharply as designed**: at `w16-point`, `v8_extent_preparation` acquisitions fell **-99.5%**, the instrumented `reservation_owner` and `resource_ledger` lock categories (slack-release call sites) fell **-93.3% / -93.7%** due to 64 KiB slack coalescing, `v8_extent_state` acquisitions fell **-56.9%**, `submission_lock_hold` fell **-38.7%** (`6.82 μs → 4.18 μs`), and `v8_frames_ready_submit` fell **-15.1% CPU / -16.8% Wall** (`6.41 / 13.67 μs → 5.44 / 11.37 μs`).
2. **End-to-end throughput, CPU/put, and P99 improved cleanly on `w16-point` and `w8-point Segment`**:
   - `w16-point Segment`: **+2.10% TP** (5/5), **-2.91% CPU/put** (5/5), **-1.57% P99**.
   - `w16-point Short`: **+2.13% TP** (4/5), **-2.50% CPU/put** (5/5), **-1.19% P99**.
   - `w8-point Segment`: **+2.37% TP** (5/5), **-2.20% CPU/put** (5/5), **-1.05% P99**.
   - `w8-point Short`: **-1.04% CPU/put** (4/5), `-0.32%` TP (`2/5` wins) and `+2.03%` P99 (including slightly negative reps 1–2 and the rep 5 outlier).
3. **Target assessment & next steps**: Across the three winning cells (`w16-point Segment`, `w16-point Short`, and `w8-point Segment`), U4.6c delivers consistent real CPU/put (`-2.20%` to `-2.91%`) and throughput (`+2.10%` to `+2.37%`) gains with improved P99 (`-1.05%` to `-1.57%`), though below the aspirational `+5%` throughput / `-5%` CPU/put stretch target. As an exception, `w8-point Short` saw a `-0.32%` throughput delta (`2/5` wins), `-1.04%` CPU/put, and `+2.03%` P99. Regression guardrails (`Point1`, `Point32`, `Batch16`, `Mixed`) have not yet been run on GCP, and `diag-s64` shows remaining Head lock-wait wall time concentrated on `mvcc_sequencer` (`2,133.79 ms` at `w16-point`) and the newly instrumented `v8_data_submission` (`531.85 ms`, with no Base baseline for delta comparison).
