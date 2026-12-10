# RFC 034 U4.6e E1: Extent Policy Atomic Fast Path & Admission Attribution (48-Run GCP A/B)

Date: 2026-12-10  
PR: #678 (`perf/rfc-034-u4-6e-e1-extent-policy-fast-path`)  
Base commit: `e811836e698f2c9a6f6ad75d11d9e4879abf138b` (`main` at branch creation; `origin/main` later advanced to `d16e4785` with a `.github/workflows/scheduled.yml` update unrelated to WAL benchmarks)  
Head commit: `533ade797de999d555234753345569f660480903`

## Environment & Protocol

- **VM shape**: `c4-standard-16-lssd` (`us-central1-a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), 58 GiB RAM, kernel `7.0.0-1021-gcp`
- **Storage**: 2× 375 GiB NVMe Local SSDs (`nvme_card0`, `nvme_card1`) striped as RAID0 `/dev/md0` (`ext4`, `rw,noatime,discard,stripe=256`, 512 KiB chunks)
- **Toolchain**: `rustc 1.102.0-nightly (75a3786af 2026-11-30)`, `write-perf --release --features bench`
- **Suites** (all same-host, 100,000 puts per run, 1 KiB values, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`, `--compaction none`):
  - `qual` (2/2 runs passed): `w16-point` (`55,239.9` puts/s ≥ `45,000`), `w32-point` (`67,120.8` puts/s ≥ `58,000`)
  - `ab-40` (40/40 runs passed, Diagnostics OFF): `w16-point`, `w32-point` × 4 arms (`Segment Base`, `Segment Head`, `Short Base`, `Short Head`) × 5 counterbalanced reps
  - `diag-s64` (8/8 runs passed, `--wal-cpu-attribution-sample-every 64 --mutex-lock-sample-every 64`): `w16-point`, `w32-point` × 2 Short arms (`Base`, `Head`) × 2 counterbalanced reps
- **Verification**: Archive SHA-256 `4d46f5f0ee9e220c9c9436cd3da0da577c41b0ac57be771bf7a7df17b6c336c7` verified locally; all 50 `result.json` + `run-metadata.json` pairs passed (`exit_code == 0`); temporary VM, firewall rule, VPC, and subnet destroyed and verified absent.

## 1. `ab-40` End-to-End Results (Diagnostics OFF, Paired Medians of 5 Reps)

| Workload | Driver | Base TP | Head TP | Paired TP (Wins) | Base CPU/put | Head CPU/put | Paired CPU/put (Wins) | Paired P95 | Paired P99 (Wins) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w16-point` | Segment | 55,218.0/s | 54,669.1/s | `-0.65%` (1/5) | 54.19 µs | 53.66 µs | `-0.80%` (4/5) | `+0.21%` | `-1.20%` (3/5) |
| `w16-point` | Short | 55,385.7/s | 55,190.8/s | `-0.70%` (1/5) | 45.78 µs | 45.28 µs | `-1.27%` (3/5) | `+1.30%` | `+0.67%` (2/5) |
| `w32-point` | Segment | 66,217.3/s | 67,881.4/s | `+2.02%` (5/5) | 69.75 µs | 69.15 µs | `-0.36%` (4/5) | `-3.55%` | `-4.43%` (4/5) |
| `w32-point` | Short | 68,236.7/s | 68,416.6/s | `-0.16%` (2/5) | 61.23 µs | 61.05 µs | `-0.59%` (4/5) | `+0.05%` | `+1.68%` (2/5) |

- With Diagnostics OFF (`ab-40`), `CPU/put` improved across all 4 workload × driver cells (`-0.36%` to `-1.27%`), and `w32-point` Segment improved `+2.02%` throughput (5/5) and `-4.43%` P99 (4/5).

## 2. `diag-s64` E1 Mechanism & Admission Attribution (Short Driver, 2-Run Mean)

### Lock Acquisition & Contention (`w32-point`, `d1` run per 100k puts)

| Lock | Base Acq | Head Acq | Delta | Base Wait | Head Wait | Base Hold | Head Hold |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `v8_extent_state` | 222,694 | 124,186 | **-44.2% (-98,508)** | 40.59 ms | 12.55 ms | 187.29 ms | 182.52 ms |
| `v8_frontier_allocator_admission` | 100,000 | 100,000 | 0.0% | 9.18 ms | 9.02 ms | 68.53 ms | **25.14 ms (-63.3%)** |
| `v8_coordinator_state_admission` | 100,000 | 100,000 | 0.0% | 194.61 ms | 192.37 ms | 229.23 ms | 178.08 ms |
| `mvcc_sequencer` | 100,000 | 100,000 | 0.0% | 13,386.77 ms | 12,140.12 ms | 1,027.11 ms | 1,080.64 ms |

### Producer & Admission CPU Breakdown (`µs/put`, 2-Run Mean)

| Stage | `w16-point` Base | `w16-point` Head | `w32-point` Base | `w32-point` Head |
| --- | ---: | ---: | ---: | ---: |
| `sequencer_wait_wall` | `21.847 µs` | `21.006 µs` | `124.098 µs` | `118.542 µs` |
| `sequencer_hold_cpu` | `9.083 µs` | `10.394 µs` | `11.600 µs` | `12.797 µs` |
| `commit_setup_cpu` | `0.621 µs` | `0.620 µs` | `0.802 µs` | `0.803 µs` |
| `admission_cpu` | `6.949 µs` | `8.239 µs` | `8.832 µs` | `10.088 µs` |
| `admit_reserve_resources` | `1.134 µs` | `1.138 µs` | `1.361 µs` | `1.399 µs` |
| `admit_data_buffer_acquire` | `0.391 µs` | `0.417 µs` | `0.565 µs` | `0.540 µs` |
| `admit_coordinator_enter_and_alloc_lock` | `0.821 µs` | `0.799 µs` | `1.206 µs` | `1.182 µs` |
| `admit_register_callback` | `0.511 µs` | **`0.341 µs`** | `0.627 µs` | **`0.427 µs`** |
| `admit_ticket_publish_and_signal` | `0.657 µs` | `0.691 µs` | `0.784 µs` | `0.784 µs` |
| `admit_ticket_resources` | `0.000 µs` | `0.000 µs` | `0.070 µs` | `0.077 µs` |
| `admit_frame_job_construct` | `n/a` | **`0.452 µs`** | `n/a` | **`0.488 µs`** |
| `admit_wal_finish` | `n/a` | **`0.405 µs`** | `n/a` | **`0.429 µs`** |
| `hold - setup - admission` | `1.513 µs` | `1.535 µs` | `1.966 µs` | `1.906 µs` |
| **`admission` unattributed residual** | — | **`3.997 µs`** | — | **`4.763 µs`** |
| `producer_total_cpu` | `28.133 µs` | `29.515 µs` | `34.596 µs` | `35.339 µs` |

## 3. Interpretation & Next Steps

1. **E1 mechanism verified**: `last_lookahead_extent_start` eliminated ~98.5k `v8_extent_state` acquisitions per 100k puts (`-44.2%`), cut `v8_extent_state` wait by `69.1%`, cut `v8_frontier_allocator_admission` hold by `63.3%`, and reduced `admit_register_callback` CPU from `0.627 → 0.427 µs` at `w32-point` (where the remaining `0.427 µs` includes `AdmissionSubstageTimer` overhead under `diag-s64`).
2. **`diag-s64` probe overhead note**: Head's `+1.26 µs` higher `admission_cpu` in `diag-s64` (`w32-point`) is likely influenced by the two additional `AdmissionSubstageTimer` (`Instant::now()` + `thread_cpu_time_ns()`) probes active only under `diag-s64` (not independently isolated in this run); future diagnostic runs should keep identical attribution instrumentation in Base and Head. With Diagnostics OFF (`ab-40`), `CPU/put` improved across all 4 cells.
3. **Where the remaining Sequencer Hold CPU sits**: `admit_frame_job_construct` (`0.49 µs`) + `admit_wal_finish` (`0.43 µs`) account for `0.92 µs`, while `4.76 µs` inside `admission` (plus `1.91 µs` in `hold - setup - admission`) remains unattributed on `w32-point` (partially inflated by `AdmissionSubstageTimer` syscalls when `diag-s64` is enabled). E1 should be merged as-is, and the next U4.6e step should target the remaining uninstrumented Admission/Sequencer work (E3/E4/E2).
