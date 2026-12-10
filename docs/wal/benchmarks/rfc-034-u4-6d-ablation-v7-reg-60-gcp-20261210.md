# RFC 034 U4.6d: 40-Run Component Ablation & 20-Run V7 Regression GCP Report (2026-12-10)

- **PR**: #674 (`perf/rfc-034-u4-6d-submission-path`)
- **Base Commit (`main`)**: `d77262b24b6fd6f035ab05d020ac1a862c4e98d9`
- **Head Commit (frozen)**: `6776dba0d00d328fdb56c9a2f164f122d67fc109`
- **4 Ablation Binaries (`write-perf --release --features bench`)**:
  - `arm_a_base` (`d77262b2`): SHA-256 `81013dad3e4b207db97b6616fdea14a610c8d725826e0a6df85ee36f4fffb44b`
  - `arm_b_v8_only` (`d77262b2` + `kv-engine/src/wal/v8/leader.rs` from `6776dba0`): SHA-256 `ebd2f6f2eea1a6538bdbe3145c115c6f36a1622847d90abfc89cd34e4ffca5e4`
  - `arm_c_permit_only` (`d77262b2` + `kv-engine/src/wal/parallel/worker.rs` from `6776dba0`): SHA-256 `add8473457a75e83882ecb767634a9b4d569b318f79b1d12d49500b8d0aa70a3`
  - `arm_d_full` (`6776dba0`): SHA-256 `96d06323227c8eb92578d03be6d066d9cb65f0b10bd6cac441312cf94fbc2ed0`
- **Local Result Archive**: `u46d-ablation-60.tar.gz` (SHA-256 `486746caf6dae5b1ba6c445b65db486fd5dc512d7fd6a82e6be9ae69fea43b66`, verified `OK`)
- **Verification**: `qual` (`complete: true`, `2/2` runs, `remote-exit.json`: `failed: false`, `runs_started: 2`), `ablation-40` (`complete: true`, `40/40` runs, `remote-exit.json`: `failed: false`, `runs_started: 40`), `v7-reg-20` (`complete: true`, `20/20` runs, `remote-exit.json`: `failed: false`, `runs_started: 20`); all 62 runs `exit_code=0`. All temporary GCP resources (VM, temporary SSH firewall rule, and isolated Terraform VPC/subnet/route) were deleted and verified absent.

---

## 1. Environment & SSD Qualification Gate

- **Instance**: GCP `c4-standard-16-lssd`, 16 vCPUs, Ubuntu 24.04 LTS (`ubuntu-2404-noble-amd64-v20261205`), 50 GB Hyperdisk Balanced boot disk
- **Storage**: 2 × 375 GiB Local NVMe SSDs in RAID0 (`/dev/md0`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stride=128,stripe-width=256`)
- **Observed I/O Configuration (V8 `qual` + `ablation-40`, 42 runs)**: `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `wal_io_stable=true`

### SSD Qualification Gate (`arm_a_base` `Segment`, Unprofiled, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` | Gate |
| --- | ---: | ---: | ---: | --- | --- |
| `qual-w16` | 55,726.3 | 53.84 | 11,869 | `true` | **PASS** (≥ 45,000) |
| `qual-w32` | 67,654.9 | 69.82 | 9,152 | `true` | **PASS** (≥ 58,000) |

---

## 2. 40-Run Component Ablation (`ablation-40`, All Diagnostics OFF)

5 counterbalanced repetitions × 2 target cells (`w8-point` `Segment`, `w16-point` `Short`) × 4 arms = **40 runs** (`--bench wal_concurrent`, `num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`).

### 5-Repetition Arm Medians & Paired-Run Median Deltas vs `arm_a_base`

| Cell | Arm | Throughput (puts/s) | CPU/put (μs) | P95 (ms) | P99 (ms) | Syncs | Paired Med TP Δ (Wins) | Paired Med CPU Δ (Wins) | Paired Med P95 Δ | Paired Med P99 Δ |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` `Segment` | `arm_a_base` | 32,223.9 | 46.40 | 0.453 | 0.698 | 12,998 | — | — | — | — |
| `w8-point` `Segment` | `arm_b_v8_only` | **33,745.2** | 46.54 | **0.423** | 0.721 | 13,025 | **+1.24%** (3/5) | **-0.32%** (3/5) | +2.11% | +6.31% |
| `w8-point` `Segment` | `arm_c_permit_only` | 33,089.1 | **46.15** | 0.421 | 0.730 | 13,017 | -0.39% (2/5) | **-0.53%** (4/5) | +1.31% | +3.91% |
| `w8-point` `Segment` | `arm_d_full` | 32,717.6 | 46.81 | 0.483 | 0.793 | 12,990 | **+0.85%** (4/5) | +1.38% (1/5) | +1.87% | +5.59% |
| `w16-point` `Short` | `arm_a_base` | 51,442.3 | 45.33 | 0.706 | 0.980 | 14,636 | — | — | — | — |
| `w16-point` `Short` | `arm_b_v8_only` | 51,779.2 | 45.08 | 0.698 | 0.965 | 14,721 | **+0.65%** (3/5) | **-0.47%** (3/5) | +0.81% | -0.26% |
| `w16-point` `Short` | `arm_c_permit_only` | 51,267.7 | **44.99** | 0.687 | 0.923 | 14,671 | -2.76% (2/5) | **-1.38%** (4/5) | -1.33% | -1.51% |
| `w16-point` `Short` | `arm_d_full` | **53,801.0** | 45.69 | **0.677** | **0.887** | 14,745 | **+4.59%** (3/5) | +0.55% (2/5) | **-3.60%** | **-9.79%** |

---

## 3. 20-Run V7 Regression Check (`v7-reg-20`, All Diagnostics OFF)

5 counterbalanced repetitions × 2 V7 workloads (`v7-w16-point`: `--bench wal_concurrent --threads 16 --num 100000 --latency-sample-every 10`; `v7-batch16`: `--bench wal_batch_concurrent --threads 16 --wal-batch-size 16 --num 200000`) × 2 arms (`arm_a_base` vs `arm_d_full`) = **20 runs** (`--value-size 1024 --target-sst-size 2147483648 --compaction none --wal --pitr --pitr-format v7 --wal-io-mode parallel`).

| Workload | `arm_a_base` TP (puts/s) | `arm_d_full` TP (puts/s) | Paired Med TP Δ (Wins) | `arm_a_base` CPU/put | `arm_d_full` CPU/put | Paired Med CPU Δ (Wins) | `arm_a_base` P95 / P99 (ms) | `arm_d_full` P95 / P99 (ms) | Paired Med P99 Δ | Syncs (`Base` / `Head`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `v7-w16-point` | 48,078.1 | **48,292.7** | -0.11% (2/5) | 53.42 μs | **53.08 μs** | +0.58% (2/5) | 0.546 / 0.788 | 0.540 / 0.783 | **-2.43%** | 8,180 / 8,160 |
| `v7-batch16` | 259,922.1 | 259,636.3 | -0.61% (2/5) | 8.10 μs | 8.10 μs | +0.06% (1/5) | — | — | — | 1,544 / 1,542 |

---

## 4. Findings & Recommendation

1. **Earlier throughput regressions did not reproduce**: Neither `w8-point` `Segment` (`+0.85%` paired median TP, `4/5` wins) nor `w16-point` `Short` (`+4.59%` paired median TP, `3/5` wins, `-9.79%` P99) reproduced the `-1.80%` / `-2.45%` throughput regressions seen in `ab-60`. However, because different VM placement, workload timing, and interactions between the V8 submission and `GroupPermit` changes cannot be ruled out, the earlier dips should not be attributed solely to random variance.
2. **Retained `w8-point` `Segment` tail-latency risk**: `w8-point` `Segment` showed a P99 regression in both rounds (`+10.64%` in `ab-60` and `+5.59%` in `ablation-40`); this tail-latency risk remains open to monitor.
3. **V7 regression check clean**: Neither `v7-w16-point` (`-0.11%` TP, `-2.43%` P99) nor `v7-batch16` (`-0.61%` TP, `8.10 → 8.10 μs` CPU/put) showed a material regression from the shared `GroupPermit` change.
4. **Recommendation**: PR #674's lock-reduction cleanups (`v8_data_submission` contention -95–96%, `GroupPermit::drop` mutex removal) are safe to merge with the `w8-point` `Segment` P99 risk noted; shift the next optimization effort to **U4.6e (`mvcc_sequencer` admission critical-section reduction)**.
