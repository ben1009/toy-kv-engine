# RFC 034 U4.6e E3: Coordinator, WAL, and Reservation Coalescing Ablation (76-Run GCP)

Date: 2026-12-10  
PR: #679 (`perf/rfc-034-u4-6e-e3-admission-work-reduction`)  
Base commit: `f1eb9fda` (`main`)  
Head commit: `6c3d02c75357cd7063f6f0bb335eab087fc5690b`

## Environment & Ablation Arms

- **VM shape**: `c4-standard-16-lssd` (`us-central1-a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), 58 GiB RAM, kernel `7.0.0-1021-gcp`
- **Storage**: 2× 375 GiB NVMe Local SSDs (`nvme_card0`, `nvme_card1`) striped as RAID0 `/dev/md0` (`ext4`, `rw,noatime,discard,stripe=256`, 512 KiB chunks)
- **Toolchain**: `rustc 1.102.0-nightly (75a3786af 2026-11-30)`, `write-perf --release --features bench`
- **Arms**:
  - **Arm A (`Base`)**: `f1eb9fda`
  - **Arm B (`Coord + WAL + Arc`)**: `f1eb9fda` + `changed_waiters` conditional `notify_all()`, borrowed `profile.load().as_ref()` in `admit_and_publish_with`, and removal of dead V8 `pitr_reserved_end.lock()`
  - **Arm C (`Coalesce Only`)**: `f1eb9fda` + `durable_retained_id` reservation coalescing in `finish_durable_batches`
  - **Arm D (`Full E3`)**: `6c3d02c75357cd7063f6f0bb335eab087fc5690b`
- **Suites** (all same-host, 100,000 puts per point run / 200,000 entries per `v7-batch16` run, 1 KiB values, `--compaction none`):
  - `qual` (2/2 runs passed): `w16-point` Segment (`> 45,000`), `w32-point` Segment (`> 58,000`)
  - `ablation-40` (40/40 runs passed, Diagnostics OFF): `w16-point-short`, `w32-point-short` × 4 arms × 5 counterbalanced reps
  - `diag-s64` (16/16 runs passed, `--wal-cpu-attribution-sample-every 64 --mutex-lock-sample-every 64`, identical instrumentation across all 4 arms): `w16-point-short`, `w32-point-short` × 4 arms × 2 counterbalanced reps
  - `v7-reg-20` (20/20 runs passed, Diagnostics OFF): `v7-w16-point`, `v7-batch16` × 2 arms (`Arm A`, `Arm D`) × 5 counterbalanced reps
- **Verification**: Archive SHA-256 `863e811560bffbbcf1fbb704a8d7c7739f898ddae8943246cec1d58a8a9ad61a` verified locally; all 78 `result.json` + `run-metadata.json` pairs passed (`exit_code == 0`); temporary VM, firewall rule, VPC, and subnet destroyed and verified absent.

## 1. `ablation-40` End-to-End Results (Short Driver, Diagnostics OFF, Paired Medians vs Arm A Base)

| Workload | Arm | Median TP | Median CPU/put | Median P95 | Median P99 | Paired TP (Wins) | Paired CPU/put (Wins) | Paired P95 | Paired P99 (Wins) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w16-point-short` | **A: Base** | 54,821.9/s | 45.84 µs | 0.679 ms | 0.890 ms | — | — | — | — |
| `w16-point-short` | **B: Coord + WAL + Arc** | 53,876.2/s | 45.21 µs | 0.685 ms | 0.904 ms | `-0.48%` (2/5) | `-1.38%` (5/5) | `+0.97%` | `+0.94%` (1/5) |
| `w16-point-short` | **C: Coalesce Only** | 53,805.3/s | 44.92 µs | 0.678 ms | 0.882 ms | `+1.89%` (3/5) | `-1.87%` (5/5) | `-1.55%` | `-2.11%` (4/5) |
| `w16-point-short` | **D: Full E3** | 55,413.3/s | 44.41 µs | 0.663 ms | 0.873 ms | `+0.93%` (4/5) | **`-2.64%` (5/5)** | `-1.57%` | `-0.71%` (4/5) |
| `w32-point-short` | **A: Base** | 68,770.0/s | 60.51 µs | 1.005 ms | 1.293 ms | — | — | — | — |
| `w32-point-short` | **B: Coord + WAL + Arc** | 69,386.8/s | 60.44 µs | 0.989 ms | 1.242 ms | `+1.03%` (5/5) | `-0.29%` (5/5) | `-2.06%` | `-3.22%` (5/5) |
| `w32-point-short` | **C: Coalesce Only** | 70,958.5/s | 60.17 µs | 0.975 ms | 1.241 ms | `+3.26%` (5/5) | `-0.57%` (5/5) | `-3.10%` | `-4.78%` (5/5) |
| `w32-point-short` | **D: Full E3** | **71,194.0/s** | 60.35 µs | **0.960 ms** | **1.179 ms** | **`+3.84%` (5/5)** | **`-1.07%` (4/5)** | **`-4.74%`** | **`-8.08%` (4/5)** |

## 2. `diag-s64` Attribution & Mutex Breakdown (2-Run Mean, Identical Instrumentation)

### Producer & Admission CPU (`µs/put`)

| Stage (`w16-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | ---: | ---: | ---: | ---: |
| `sequencer_wait_wall` | `20.147 µs` | `20.010 µs` | `17.261 µs` | `16.324 µs` |
| `sequencer_hold_cpu` | `10.542 µs` | `10.422 µs` | `10.131 µs` | **`10.069 µs`** |
| `admission_cpu` | `8.418 µs` | `8.336 µs` | `8.033 µs` | **`7.924 µs`** |
| `admit_reserve_resources` | `1.404 µs` | `1.309 µs` | `1.080 µs` | **`1.022 µs`** |
| `admit_coordinator_enter_and_alloc_lock` | `0.730 µs` | `0.780 µs` | `0.811 µs` | `0.784 µs` |
| `admit_ticket_publish_and_signal` | `0.701 µs` | `0.649 µs` | `0.652 µs` | **`0.621 µs`** |
| `admit_wal_finish` | `0.424 µs` | `0.373 µs` | `0.376 µs` | **`0.366 µs`** |
| `producer_total_cpu` | `29.921 µs` | `29.593 µs` | `29.572 µs` | **`29.217 µs`** |

| Stage (`w32-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | ---: | ---: | ---: | ---: |
| `sequencer_wait_wall` | `115.849 µs` | `111.527 µs` | `105.697 µs` | **`102.160 µs`** |
| `sequencer_hold_cpu` | `13.835 µs` | `12.974 µs` | **`12.627 µs`** | `12.728 µs` |
| `admission_cpu` | `11.126 µs` | `10.298 µs` | **`10.004 µs`** | `10.007 µs` |
| `admit_reserve_resources` | `2.148 µs` | `1.487 µs` | `1.291 µs` | **`1.256 µs`** |
| `admit_coordinator_enter_and_alloc_lock` | `1.263 µs` | `1.200 µs` | `1.277 µs` | `1.293 µs` |
| `admit_ticket_publish_and_signal` | `0.753 µs` | `0.730 µs` | `0.721 µs` | **`0.697 µs`** |
| `admit_wal_finish` | `0.433 µs` | `0.408 µs` | **`0.391 µs`** | `0.395 µs` |
| `producer_total_cpu` | `36.780 µs` | `35.901 µs` | **`35.623 µs`** | `35.884 µs` |

### Mutex Wait / Hold (`ms` per 100k puts, 2-Run Mean)

| Mutex (`w16-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | --- | --- | --- | --- |
| `mvcc_sequencer` | 2008.8w / 653.6h | 1973.8w / 647.4h | 1626.4w / 627.0h | **1647.0w / 613.9h** |
| `reservation_owner_admission` | 18.5w / 121.3h | 17.4w / 114.7h | 15.6w / 104.7h | **13.6w / 100.1h** |
| `resource_ledger_admission` | 11.9w / 40.9h | 9.9w / 38.6h | 9.9w / 31.8h | **10.0w / 32.7h** |
| `reservation_owner_retire` | 8.4w / 61.3h | 1.3w / 59.5h | 2.7w / 40.2h | **1.4w / 44.6h** |
| `resource_ledger_retire` | 1.4w / 48.7h | 1.1w / 46.8h | 1.6w / 30.5h | **1.5w / 35.2h** |
| `v8_coordinator_state_admission` | 91.0w / 137.4h | 94.8w / 136.3h | 94.4w / 135.9h | 95.3w / 130.9h |

| Mutex (`w32-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | --- | --- | --- | --- |
| `mvcc_sequencer` | 11913.0w / 994.7h | 11105.8w / 1111.6h | 10846.0w / 958.5h | **10443.6w / 985.6h** |
| `reservation_owner_admission` | 25.4w / 136.4h | 29.4w / 251.5h | 19.3w / 118.7h | **21.9w / 118.1h** |
| `resource_ledger_admission` | 11.3w / 42.6h | 11.5w / 43.4h | 10.3w / 33.4h | **11.3w / 35.1h** |
| `reservation_owner_retire` | 2.0w / 52.2h | 1.9w / 63.0h | 1.4w / 41.9h | **1.7w / 43.4h** |
| `resource_ledger_retire` | 0.8w / 43.4h | 0.9w / 52.6h | 0.9w / 32.4h | **0.9w / 34.1h** |
| `v8_coordinator_state_admission` | 206.4w / 169.8h | 220.1w / 167.6h | 212.1w / 164.8h | 242.7w / 166.1h |

## 3. `v7-reg-20` V7 Regression (Arm D Full vs Arm A Base)

| Workload | Base TP | Head TP | Paired TP (Wins) | Base CPU/put | Head CPU/put | Paired CPU/put (Wins) | Paired P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `v7-w16-point` | 48,708.4/s | 48,296.0/s | `+0.07%` (3/5) | 52.96 µs | 53.13 µs | `+0.16%` (2/5) | `-0.95%` |
| `v7-batch16` | 259,471.4/s | 259,350.9/s | `+0.09%` (3/5) | 8.09 µs | 8.10 µs | `+0.04%` (2/5) | `+0.00%` |

## 4. `seg-reg-40` V8 Segment / Batch16 / Mixed Regression (Separate Ephemeral Host)

- **Environment**: Separate `c4-standard-16-lssd` (`us-central1-a`), `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 58 GiB RAM, kernel `7.0.0-1021-gcp`, 2× 375 GiB NVMe RAID0 `/dev/md0` (`ext4`, `rw,noatime,discard,stripe=256`), `rustc 1.102.0-nightly (75a3786af 2026-11-30)`.
- **Verification**: `qual` (`2/2` passed: `qual-w16` `53,981.0/s`, `qual-w32` `66,644.5/s`), `seg-reg-40` (`40/40` passed, Diagnostics OFF, `Segment` driver, 5 counterbalanced reps), archive SHA-256 `61005874e83d9cbb5dccef3e5ab9cacbb5b36bec4c4db6a50bcee10fe4c404e0` verified locally; temporary VM, firewall rule, VPC, and subnet destroyed and verified absent.

| Workload | Base TP | Head TP | Paired TP (Wins) | Base CPU/put | Head CPU/put | Paired CPU/put (Wins) | Paired P95 | Paired P99 (Wins) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point-segment` | 34,219.9/s | 35,658.2/s | **`+2.64%` (5/5)** | 48.34 µs | 46.33 µs | **`-3.33%` (5/5)** | `-1.16%` | `+4.22%` (2/5) |
| `w32-point-segment` | 66,511.1/s | 68,686.5/s | **`+1.88%` (4/5)** | 69.40 µs | 69.54 µs | `-0.31%` (4/5) | `-1.82%` | **`-2.31%` (5/5)** |
| `w16-batch16-segment` | 409,033.3/s | 412,764.1/s | **`+3.66%` (4/5)** | 7.81 µs | 7.72 µs | `-2.37%` (4/5) | **`-8.63%`** | **`-11.73%` (3/5)** |
| `w10-mixed_p8_b2-segment` | 109,271.9/s | 111,644.4/s | `+0.52%` (4/5) | 16.20 µs | 15.81 µs | **`-0.94%` (5/5)** | `-2.34%` | `+1.52%` (2/5) |

## 5. Conclusions

1. **Full E3 (`Arm D`) delivers consistent gains on `Short`**: `+3.84%` throughput (5/5), `-1.07%` CPU/put (4/5), and `-8.08%` P99 (4/5) at `w32-point-short`; `-2.64%` CPU/put (5/5) and `+0.93%` throughput (4/5) at `w16-point-short`.
2. **Reservation coalescing (`Arm C`) is the primary driver and reduces both Admission and Retirement lock hold**: Keeping the durable reservation `AHashMap` bounded to `O(1 + N_active + N_fallback)` rather than `O(N)` cut `admit_reserve_resources` CPU by `39.9%` in `Arm C` (`2.148 → 1.291 µs`) and `41.5%` in `Arm D` (`2.148 → 1.256 µs`) at `w32-point-short`, while reducing `reservation_owner_retire` / `resource_ledger_retire` hold times by `17–28%` across `w16`/`w32` (confirming no cost shift to Durability Retirement).
3. **`Arm B` adds clean incremental gains**: `changed_waiters`, `profile.load().as_ref()`, and removing `pitr_reserved_end.lock()` reduced `admit_ticket_publish_and_signal` and `admit_wal_finish` CPU and contributed `+1.03%` (5/5) throughput and `-3.22%` (5/5) P99 at `w32-point-short`.
4. **V7 and V8 Segment regressions are clean**: Both `v7-reg-20` (`v7-w16-point` `+0.07%` TP, `v7-batch16` `+0.09%` TP) and `seg-reg-40` (`w8-point-segment` `+2.64%`, `w32-point-segment` `+1.88%`, `w16-batch16-segment` `+3.66%`, `w10-mixed_p8_b2-segment` `+0.52%`, all 4 with lower CPU/put) show positive or neutral results with no regression.
