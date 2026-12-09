# RFC 034 U4.6b: Off-Sequencer Point Resource Reservation — 80-Run GCP A/B Report (2026-12-09)

- **PR**: #670 (`perf/rfc-034-u4-6b-off-sequencer-reservation`)
- **Commit (frozen single binary)**: `eb179b744ba5970d98f9d9412059611530b70276` (`write-perf` `--features bench` SHA-256 `5b92b2fcd1d89e2bb642af90137157eafb6c4be9431173cc23a364abf08d9317`)
- **Local Result Archive**: `u46b-ab-80.tar.gz` (`2,857,988` bytes, SHA-256 `21b8a0eab251e2a579472cc9db9231ff4c84d97a3e6b3ffb1fa645dcd6d761d2`, verified OK)
- **Verification**: `ab-80` (`complete: true`, `80/80` runs, `remote-exit.json`: `failed: false`, `runs_started: 80`), `diag-s64` (`complete: true`, `8/8` runs, `remote-exit.json`: `failed: false`, `runs_started: 8`), `qual` (`2/2` runs); all runs `exit_code=0`, `wal_io_stable=true`. All temporary GCP resources (VM, boot disk, SSH firewall rule, subnet, isolated VPC) were deleted and verified absent.

---

## 1. Environment & SSD Qualification Gate

- **Instance**: GCP `c4-standard-16-lssd` (`walbench-u46b-ab`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), Ubuntu 24.04.5 LTS (`ubuntu-2404-noble-amd64-v20261205`), Linux `7.0.0-1021-gcp`
- **Storage**: 2 × 375 GiB Local NVMe SSDs in RAID0 (`/dev/md127`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stripe=256`)
- **Observed I/O Configuration (all runs)**: `wal_format_version=8`, `wal_io_mode=parallel`, `v8_data_backend=worker`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `wal_io_stable=true`

### SSD Qualification Gate (`Segment`, Unprofiled, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` | Gate |
| --- | ---: | ---: | ---: | --- | --- |
| `qual-w16` | 54,673.7 | 55.75 | 11,902 | `true` | **PASS** (≥ 45,000) |
| `qual-w32` | 65,113.8 | 70.60 | 9,335 | `true` | **PASS** (≥ 58,000) |

---

## 2. 80-Run Main A/B Matrix (All Heavy Diagnostics OFF)

5 counterbalanced repetitions × 4 workloads × 4 arms = **80 runs** (`num=100,000`, `value_size=1024`, `target_sst_size=2147483648`, `compaction=none`, `latency_sample_every=10`, `--wal --pitr --pitr-format v8 --wal-io-mode parallel`):

- **`arm_a_segment_off`**: `Segment` driver, `TOYKV_BENCH_V8_POINT_PRERESERVE` unset (`OFF`)
- **`arm_b_segment_on`**: `Segment` driver, `TOYKV_BENCH_V8_POINT_PRERESERVE=1` (`ON`)
- **`arm_c_short_off`**: `worker_local` + `short` + `event_driven` (5 μs) + `io_uring`, `TOYKV_BENCH_V8_POINT_PRERESERVE` unset (`OFF`)
- **`arm_d_short_on`**: `worker_local` + `short` + `event_driven` (5 μs) + `io_uring`, `TOYKV_BENCH_V8_POINT_PRERESERVE=1` (`ON`)

### 5-Repetition Arm Medians & Paired-Run Median Deltas

| Workload | Arm | Throughput (puts/s) | CPU/put (μs) | P95 (ms) | P99 (ms) | Prereserve Hits / Att | Consumed | Paired Med TP Δ | Paired Med CPU Δ | Paired Med P99 Δ |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w1-point` | `A: Seg OFF` | 7,213.5 | 76.39 | 0.203 | 0.414 | 0 / 0 | 0 | — | — | — |
| `w1-point` | `B: Seg ON` | 7,124.2 | 78.01 | 0.183 | 0.427 | 100,000 / 100,000 | 100,000 | **-1.24%** | +0.59% | +3.37% |
| `w1-point` | `C: Short OFF` | 6,633.3 | 70.76 | 0.174 | 0.441 | 0 / 0 | 0 | — | — | — |
| `w1-point` | `D: Short ON` | 6,656.6 | 70.61 | 0.172 | 0.456 | 100,000 / 100,000 | 100,000 | **+0.35%** | +0.03% | +7.26% |
| `w8-point` | `A: Seg OFF` | 34,563.6 | 48.35 | 0.382 | 0.642 | 0 / 0 | 0 | — | — | — |
| `w8-point` | `B: Seg ON` | 35,752.3 | 46.84 | 0.375 | 0.639 | 100,000 / 100,000 | 100,000 | **+3.99%** | -3.65% | +2.98% |
| `w8-point` | `C: Short OFF` | 35,164.0 | 38.93 | 0.444 | 0.785 | 0 / 0 | 0 | — | — | — |
| `w8-point` | `D: Short ON` | 35,329.6 | 38.90 | 0.430 | 0.761 | 100,000 / 100,000 | 100,000 | **+0.42%** | -0.38% | -1.58% |
| `w16-point` | `A: Seg OFF` | 54,186.1 | 55.60 | 0.579 | 0.796 | 0 / 0 | 0 | — | — | — |
| `w16-point` | `B: Seg ON` | 54,921.1 | 54.83 | 0.575 | 0.797 | 100,000 / 100,000 | 100,000 | **+1.28%** | -1.58% | -0.85% |
| `w16-point` | `C: Short OFF` | 53,897.5 | 47.34 | 0.663 | 0.869 | 0 / 0 | 0 | — | — | — |
| `w16-point` | `D: Short ON` | 53,655.7 | 46.99 | 0.668 | 0.871 | 100,000 / 100,000 | 100,000 | **-0.74%** | +0.15% | +2.44% |
| `w10-mixed_p8_b2` | `A: Seg OFF` | 110,229.8 | 15.94 | 0.550 | 0.798 | 0 / 0 | 0 | — | — | — |
| `w10-mixed_p8_b2` | `B: Seg ON` | 111,443.5 | 15.84 | 0.510 | 0.765 | 20,311 / 20,311 | 20,311 | **+1.13%** | -0.25% | -4.13% |
| `w10-mixed_p8_b2` | `C: Short OFF` | 109,945.0 | 14.23 | 0.588 | 0.806 | 0 / 0 | 0 | — | — | — |
| `w10-mixed_p8_b2` | `D: Short ON` | 109,849.7 | 14.11 | 0.599 | 0.822 | 21,117 / 21,117 | 21,117 | **-0.41%** | -0.96% | +1.97% |

> Mixed split P99 medians (`point_latency` / `batch_latency`, ms):
> - `A: Seg OFF`: `0.789` / `0.800`; `B: Seg ON`: `0.731` / `0.822`
> - `C: Short OFF`: `0.804` / `0.822`; `D: Short ON`: `0.812` / `0.818`
> - Across all 40 `ON` runs (`B` and `D`), `point_prereserve` hit rate was **100.0%**, consumption rate was **100.0%**, and `quota_fallbacks = 0`, `owner_mismatch = 0`. Zero fallbacks under `w10-mixed_p8_b2` do **not** prove batches are immune to quota starvation, because this benchmark did not exercise quota-pressure scenarios.

---

## 3. Low-Frequency Diagnostic Check (`diag-s64`, `sample_every=64`, 8 Runs)

> **Note**: Diagnostic runs (`--wal-cpu-attribution-sample-every 64 --mutex-lock-sample-every 64`) are for attribution only and must not be reported as unprofiled throughput scores.

2 counterbalanced repetitions × 2 workloads (`w8-point`, `w16-point`) × 2 arms (`arm_c_short_off`, `arm_d_short_on`):

### Mutex Contention Shift (`mvcc_sequencer` vs `reservation_owner_admission`, 2-Rep Means)

| Workload | Arm | `mvcc_sequencer` Cont | `mvcc_sequencer` Wait (ms) | `mvcc_sequencer` Hold (ms) | `reservation_owner_admission` Cont | `reservation_owner_admission` Wait (ms) | `reservation_owner_admission` Hold (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `w8-point` | `C: Short OFF` | 29,615 | 310.69 | 509.46 | 2,436 | 53.73 | 138.68 |
| `w8-point` | `D: Short ON` | **17,756** | **155.46** | **264.86** | **20,672** | **377.44** | 107.89 |
| `w16-point` | `C: Short OFF` | 55,605 | 2,641.30 | 984.11 | 4,864 | 106.34 | 303.93 |
| `w16-point` | `D: Short ON` | **41,366** | **1,570.17** | **546.38** | **31,410** | **620.12** | 151.94 |

### Sampled Producer Sub-stages (μs/put, 2-Rep Means)

| Stage | `w8` OFF (CPU / Wall) | `w8` ON (CPU / Wall) | `w16` OFF (CPU / Wall) | `w16` ON (CPU / Wall) |
| --- | ---: | ---: | ---: | ---: |
| `sequencer_wait` | 1.43 / 4.75 | 1.05 / 2.02 | 3.74 / 24.12 | 2.82 / 16.03 |
| `sequencer_hold` | 7.66 / 8.29 | 6.55 / 6.83 | 10.51 / 11.56 | 8.61 / 9.83 |
| `admission` | 6.00 / 6.61 | 4.93 / 5.20 | 8.26 / 9.22 | 6.50 / 7.67 |
| — `admit_reserve_resources` | 1.20 / 1.51 | **0.33 / 0.33** | 2.12 / 2.17 | **0.40 / 0.41** |
| — `admit_data_buffer_acquire` | 0.32 / 0.31 | 0.28 / 0.28 | 0.42 / 0.42 | 0.34 / 0.34 |
| `frame_finish` | 11.59 / 14.61 | 11.77 / 15.17 | 11.15 / 18.06 | 12.05 / 22.14 |
| **`producer_total`** | 25.32 / 32.45 | 25.20 / 30.78 | 31.37 / 59.95 | 31.16 / 59.91 |

> **Instrumentation caveat**: In `mvcc.rs:1663`, off-sequencer pre-reservation executes before buffer-preallocation timing starts and lacks its own dedicated stage timer, so the sampled sub-stage table cannot fully account for producer time migration between `OFF` and `ON`.

---

## 4. Conclusions

1. **Pre-reservation hit and consumption targets were met (`100%` hit, `100%` consumed)**, and `Mixed` batch writes saw `0` fallbacks; however, zero fallbacks under `w10-mixed_p8_b2` do **not** prove batches are immune to quota starvation, as this benchmark did not exercise quota-pressure scenarios.
2. **`mvcc_sequencer` hold and wait dropped substantially**, confirming the mechanism works: at `w16-point`, `admit_reserve_resources` dropped from `2.17 μs` to `0.41 μs`, `mvcc_sequencer` hold dropped `-44.5%` (`984.11 ms → 546.38 ms`), and `mvcc_sequencer` wait dropped `-40.6%` (`2,641.30 ms → 1,570.17 ms`).
3. **End-to-end throughput targets were NOT met (`w16` ≥ +5% missed)**:
   - `Segment`: `w8` `+3.99%`, `w16` `+1.28%`, `Mixed` `+1.13%`, `w1` `-1.24%`.
   - `Short`: `w8` `+0.42%`, `w16` `-0.74%`, `Mixed` `-0.41%`, `w1` `+0.35%`.
4. **Primary observed contention shift (not a complete causal proof)**: moving `WalV8ReservationOwner::reserve_batch` out of `mvcc_sequencer` did not make reservation lock-free—it shifted lock contention onto `reservation_owner_admission` (`w16` contention jumped `6.5×` from `4,864` to `31,410`, wait jumped `+514 ms`; `w8` jumped `8.5×` from `2,436` to `20,672`, wait jumped `+324 ms`). However, combined wait across those two locks still decreased by ~`557 ms` at `w16` (`-1,071 ms` sequencer wait vs `+514 ms` owner wait), and other stages also shifted—most notably `frame_finish` wall time rising from `18.06 μs` to `22.14 μs` (`+4.08 μs`, with `v8_frames_ready_submit` rising from `13.08 μs` to `16.96 μs`)—leaving `producer_total` wall time at `w16` essentially unchanged (`59.95 μs → 59.91 μs`).
5. **Recommendation**: U4.6b ends here without promotion to production default. Keep PR #670's experimental code unmerged on its experimental branch (`perf/rfc-034-u4-6b-off-sequencer-reservation`), merge this report independently into `main`, and pivot U4.6c to reducing per-point-put work (`frame_finish` and Point-path allocations) rather than moving locks.
