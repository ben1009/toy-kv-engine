# RFC 034 U4.6e E4: Lazy BatchOperation Arc, Borrowed FrameJob, and Allocation Rounding Ablation (76-Run GCP)

Date: 2026-12-10  
PR: #680 (`perf/rfc-034-u4-6e-e4-allocation-and-arc-reduction`)  
Base commit: `d29601a2be152d8dcd460498be46924adbe4c1fa` (`main`)  
Head commit: `29cb2e7f4b84be8db67d0dc6cfd1d85f0850c18e`

## Environment & Ablation Arms

- **VM shape**: `c4-standard-16-lssd` (`us-central1-a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), kernel `7.0.0-1021-gcp`
- **Storage**: 2× 375 GiB NVMe Local SSDs (`nvme_card0`, `nvme_card1`) striped as RAID0 `/dev/md0` (`ext4`, `rw,relatime,discard,stripe=256`, 512 KiB chunks)
- **Toolchain**: `rustc 1.102.0-nightly` (pinned via `rust-toolchain`), `write-perf --release --features bench`
- **Arms**:
  - **Arm A (`Base`)**: `d29601a2be152d8dcd460498be46924adbe4c1fa`
  - **Arm B (`Lazy Arc`)**: `d29601a2` + `WalV7BatchOperationHandle` lazy `Arc` allocation in `wal/v7/admission.rs` and `wal/parallel/runtime.rs`
  - **Arm C (`Borrowed FrameJob`)**: `d29601a2` + borrowed `&'a WalV8ParallelWriter` in `WalV8FrameJob` (`wal/v8/leader.rs`, `wal.rs`, `mem_table.rs`); power-of-two `round_up_to_source_allocation_unit` (`wal/v8/resource.rs`) was included in **Arm D (`Full E4`)**
  - **Arm D (`Full E4`)**: `29cb2e7f4b84be8db67d0dc6cfd1d85f0850c18e`
- **Suites** (all same-host, 100,000 puts per point run / 200,000 entries per `v7-batch16` run, 1 KiB values, `--compaction none`):
  - `qual` (2/2 runs passed): `w16-point` Segment (`57,357.4/s` > `45,000`), `w32-point` Segment (`69,656.2/s` > `58,000`)
  - `ablation-40` (40/40 runs passed, Diagnostics OFF): `w16-point-short`, `w32-point-short` × 4 arms × 5 counterbalanced reps
  - `diag-s64` (16/16 runs passed, `--wal-cpu-attribution-sample-every 64 --mutex-lock-sample-every 64`, identical instrumentation across all 4 arms): `w16-point-short`, `w32-point-short` × 4 arms × 2 counterbalanced reps
  - `v7-reg-20` (20/20 runs passed, Diagnostics OFF): `v7-w16-point`, `v7-batch16` × 2 arms (`Arm A`, `Arm D`) × 5 counterbalanced reps
- **Verification**: Archive SHA-256 `1af66cacd44c7121c76ca93c1881042a148ed1e68ef5e42e55e1eefd4e276f43` verified locally; all 78 `result.json` + `run-metadata.json` pairs passed (`exit_code == 0`); temporary VM, firewall rule, VPC, and subnet destroyed and verified absent.

## 1. `ablation-40` End-to-End Results (Short Driver, Diagnostics OFF, Paired Medians vs Arm A Base)

| Workload | Arm | Median TP | Median CPU/put | Median P95 | Median P99 | Paired TP (Wins) | Paired CPU/put (Wins) | Paired P95 | Paired P99 (Wins) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `w16-point-short` | **A: Base** | 57,272.6/s | 44.55 µs | 0.643 ms | 0.846 ms | — | — | — | — |
| `w16-point-short` | **B: Lazy Arc** | 57,426.2/s | 44.55 µs | 0.658 ms | 0.851 ms | `-0.02%` (2/5) | `-0.37%` (3/5) | `+2.14%` | `+0.72%` (1/5) |
| `w16-point-short` | **C: Borrowed FrameJob** | 56,933.4/s | **43.75 µs** | 0.659 ms | 0.855 ms | `-0.15%` (2/5) | **`-1.46%` (5/5)** | `+3.37%` | `+0.99%` (2/5) |
| `w16-point-short` | **D: Full E4** | **57,433.0/s** | 44.17 µs | 0.652 ms | **0.843 ms** | **`+0.22%` (4/5)** | `-1.22%` (4/5) | `+1.50%` | **`-0.13%` (3/5)** |
| `w32-point-short` | **A: Base** | 71,612.7/s | 60.19 µs | 0.967 ms | 1.193 ms | — | — | — | — |
| `w32-point-short` | **B: Lazy Arc** | 71,834.8/s | 60.15 µs | 0.954 ms | 1.208 ms | `+0.31%` (3/5) | `-0.06%` (4/5) | `-1.68%` | `+1.11%` (2/5) |
| `w32-point-short` | **C: Borrowed FrameJob** | 72,823.2/s | **59.89 µs** | **0.938 ms** | **1.143 ms** | `+1.57%` (5/5) | `-0.11%` (4/5) | **`-3.40%`** | **`-2.88%` (5/5)** |
| `w32-point-short` | **D: Full E4** | **73,142.6/s** | 59.93 µs | 0.941 ms | 1.177 ms | **`+1.67%` (5/5)** | **`-0.52%` (5/5)** | `-3.22%` | `-1.31%` (4/5) |

## 2. `diag-s64` Attribution & Mutex Breakdown (2-Run Mean, Identical Instrumentation)

### Producer & Admission CPU (`µs/put`)

| Stage (`w16-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | ---: | ---: | ---: | ---: |
| `sequencer_wait_wall` | `16.356 µs` | `17.166 µs` | `16.334 µs` | **`15.887 µs`** |
| `sequencer_hold_cpu` | `10.159 µs` | `10.182 µs` | **`9.761 µs`** | `9.830 µs` |
| `admission_cpu` | `8.036 µs` | `8.033 µs` | **`7.668 µs`** | `7.708 µs` |
| `admit_reserve_resources` | `1.033 µs` | **`0.982 µs`** | `1.038 µs` | `1.000 µs` |
| `admit_frame_job_construct` | `0.484 µs` | `0.479 µs` | **`0.300 µs`** | `0.312 µs` |
| `admit_coordinator_enter_and_alloc_lock` | `0.811 µs` | `0.827 µs` | **`0.791 µs`** | `0.801 µs` |
| `admit_ticket_publish_and_signal` | `0.662 µs` | `0.661 µs` | **`0.654 µs`** | `0.656 µs` |
| `admit_wal_finish` | `0.379 µs` | **`0.363 µs`** | `0.371 µs` | `0.366 µs` |
| `frame_finish_cpu` | `10.288 µs` | `10.301 µs` | **`10.265 µs`** | `10.393 µs` |
| `producer_total_cpu` | `29.570 µs` | `29.436 µs` | **`28.999 µs`** | `29.092 µs` |

| Stage (`w32-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | ---: | ---: | ---: | ---: |
| `sequencer_wait_wall` | `104.453 µs` | `99.537 µs` | **`93.106 µs`** | `94.419 µs` |
| `sequencer_hold_cpu` | `12.719 µs` | `12.862 µs` | `12.729 µs` | **`12.602 µs`** |
| `admission_cpu` | `9.906 µs` | `10.108 µs` | `9.994 µs` | **`9.847 µs`** |
| `admit_reserve_resources` | `1.229 µs` | **`1.208 µs`** | `1.319 µs` | `1.228 µs` |
| `admit_frame_job_construct` | `0.512 µs` | `0.542 µs` | **`0.333 µs`** | `0.339 µs` |
| `admit_coordinator_enter_and_alloc_lock` | `1.234 µs` | **`1.225 µs`** | `1.291 µs` | `1.280 µs` |
| `admit_ticket_publish_and_signal` | **`0.700 µs`** | `0.751 µs` | `0.764 µs` | `0.740 µs` |
| `admit_wal_finish` | `0.386 µs` | **`0.376 µs`** | `0.377 µs` | `0.380 µs` |
| `frame_finish_cpu` | `9.975 µs` | `10.011 µs` | **`9.889 µs`** | `9.975 µs` |
| `producer_total_cpu` | `36.093 µs` | `35.760 µs` | `35.628 µs` | **`35.533 µs`** |

### Mutex Wait / Hold (`ms` per 100k puts, 2-Run Mean)

| Mutex (`w16-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | --- | --- | --- | --- |
| `mvcc_sequencer` | 1518.9w / 604.3h | 1587.1w / 620.9h | 1493.3w / 594.2h | **1445.8w / 578.6h** |
| `reservation_owner_admission` | 12.9w / 104.3h | 13.9w / 100.2h | 13.4w / 98.4h | **11.3w / 94.9h** |
| `resource_ledger_admission` | 11.2w / 32.9h | 11.6w / 31.0h | 10.2w / 31.5h | 10.2w / 32.5h |
| `reservation_owner_retire` | 1.9w / 43.1h | 1.4w / 44.7h | **1.4w / 40.0h** | 2.0w / 44.1h |
| `resource_ledger_retire` | 1.4w / 32.9h | 1.8w / 34.7h | **1.8w / 29.3h** | 1.2w / 33.1h |
| `v8_coordinator_state_admission` | 80.8w / 130.6h | 98.5w / 132.1h | 98.9w / 127.8h | 88.2w / 131.7h |

| Mutex (`w32-point-short`) | Arm A | Arm B | Arm C | Arm D |
| --- | --- | --- | --- | --- |
| `mvcc_sequencer` | 10189.8w / 920.5h | 10350.9w / 968.8h | 10141.5w / 940.8h | **10070.2w / 953.5h** |
| `reservation_owner_admission` | 21.4w / 114.9h | 24.2w / 117.2h | 21.1w / 119.4h | 23.9w / 112.3h |
| `resource_ledger_admission` | 10.8w / 34.8h | 11.6w / 35.9h | 10.5w / 35.8h | 11.6w / 33.9h |
| `reservation_owner_retire` | 2.0w / 43.8h | 1.4w / 42.6h | 1.1w / 40.9h | 1.5w / 41.3h |
| `resource_ledger_retire` | 1.0w / 33.3h | 0.8w / 32.7h | 1.0w / 31.6h | 0.8w / 33.9h |
| `v8_coordinator_state_admission` | 178.8w / 165.9h | 216.7w / 167.3h | 210.2w / 168.3h | 219.5w / 167.5h |

## 3. `v7-reg-20` V7 Regression (Arm D Full vs Arm A Base)

| Workload | Base TP | Head TP | Paired TP (Wins) | Base CPU/put | Head CPU/put | Paired CPU/put (Wins) | Paired P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `v7-w16-point` | 48,594.1/s | 48,218.8/s | `+0.24%` (3/5) | 52.66 µs | 53.36 µs | `+1.29%` (0/5) | `-1.00%` |
| `v7-batch16` | 255,901.2/s | 255,945.8/s | `+0.03%` (4/5) | 8.13 µs | 8.23 µs | `+1.49%` (0/5) | `+0.00%` |

## 4. `final-reg-60` Final V7/V8 Regression (Converged Head `a2c7b0eb` vs Base `d29601a2`, Separate Ephemeral Host)

- **Environment**: Separate `c4-standard-16-lssd` (`us-central1-a`), `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, kernel `7.0.0-1021-gcp`, 2× 375 GiB NVMe RAID0 `/dev/md0` (`ext4`, `rw,relatime,discard,stripe=256`, 512 KiB chunks).
- **Verification**: `qual` (`2/2` passed: `qual-w16` `50,952.3/s`, `qual-w32` `69,817.3/s`), `final-reg-60` (`60/60` passed, Diagnostics OFF, 5 counterbalanced reps), archive SHA-256 `8547989fa46705fd855288587eec43d5542ff9d66900ecce6b3139153bfb8a92` verified locally; temporary VM, firewall rule, VPC, and subnet destroyed and verified absent.

| Workload | Base TP | Head TP | Paired TP (Wins) | Base CPU/put | Head CPU/put | Paired CPU/put (Wins) | Paired P95 (Wins) | Paired P99 (Wins) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `v7-w16-point` | 46,250.2/s | 47,101.9/s | **`+1.84%` (4/5)** | 52.86 µs | 53.48 µs | `+0.48%` (2/5) | **`-3.02%` (4/5)** | **`-5.83%` (5/5)** |
| `v7-batch16` | 256,555.2/s | 256,612.5/s | `+0.03%` (3/5) | 8.09 µs | 8.07 µs | **`-0.47%` (3/5)** | — | — |
| `w8-point-segment` | 33,995.1/s | 34,520.2/s | `+0.19%` (3/5) | 45.66 µs | 44.93 µs | **`-1.79%` (4/5)** | **`-3.38%` (4/5)** | **`-2.55%` (4/5)** |
| `w32-point-segment` | 68,105.3/s | 68,918.7/s | **`+1.22%` (5/5)** | 69.27 µs | 69.24 µs | `-0.02%` (3/5) | `+0.57%` (2/5) | **`-1.83%` (4/5)** |
| `w32-point-short` | 70,472.4/s | 70,182.6/s | `-0.30%` (2/5) | 60.84 µs | 60.71 µs | `-0.20%` (3/5) | `-0.78%` (4/5) | **`-3.84%` (4/5)** |
| `w16-batch16-segment` | 396,009.8/s | 400,548.2/s | `+0.68%` (4/5) | 7.60 µs | 7.68 µs | `+1.00%` (1/5) | `-0.72%` (3/5) | `+63.07%` (0/5) |

- **V7 CPU/put regression resolved**: With Lazy `WalV7BatchOperationHandle` reverted, `v7-batch16` CPU/put improved to `-0.47%` (`3/5` wins, vs `+1.49%` `0/5` in `v7-reg-20`) and `v7-w16-point` CPU/put settled to `+0.48%` (`2/5` wins, vs `+1.29%` `0/5`) alongside `+1.84%` throughput (`4/5`) and `-5.83%` P99 (`5/5`).
- **`w16-batch16-segment` P99 note**: Throughput (`+0.68%`, `4/5`) and P95 (`-0.72%`, `3/5`) improved slightly, while P99 increased across all 5 reps (`1.054 → 1.616 ms` median, `+63.07%`, `0/5`).

## 5. `batch16-ablation-28` Batch16 Segment P99 Ablation (Separate Ephemeral Host)

- **Environment**: Separate `c4-standard-16-lssd` (`us-central1-a`), `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, kernel `7.0.0-1021-gcp`, 2× 375 GiB NVMe RAID0 `/dev/md0` (`ext4`, `rw,relatime,discard,stripe=256`, 512 KiB chunks).
- **Arms**:
  - **Arm A (`Base`)**: `d29601a2be152d8dcd460498be46924adbe4c1fa`
  - **Arm B (`Borrowed Only`)**: `d29601a2` + Borrowed `WalV8FrameJob` (`wal/v8/leader.rs`, `wal.rs`, `mem_table.rs`)
  - **Arm C (`Round Up Only`)**: `d29601a2` + power-of-two `round_up` (`wal/v8/resource.rs`)
  - **Arm D (`Head`)**: `a2c7b0eb118bee1f7bf1470e4e30b4630e6a3411`
- **Verification**: `qual` (`2/2` passed: `qual-w16` `55,103.4/s`, `qual-w32` `69,806.3/s`), `batch16-ablation-20` (`20/20` passed, Diagnostics OFF, 5 counterbalanced reps), `batch16-diag-8` (`8/8` passed, `--mutex-lock-sample-every 64`; `--wal-cpu-attribution-sample-every` requires `--bench wal_concurrent`), archive SHA-256 `8c4be0449c42959776c6e6cfd737650096136086750f80e392130b1f8f9b6a6d` verified locally; temporary VM, firewall rule, VPC, and subnet destroyed and verified absent.

| Arm | Median TP | Paired TP (Wins) | Median CPU/put | Paired CPU (Wins) | Median P95 | Paired P95 | Median P99 | Paired P99 (Wins) | Median P99.9 | Paired P99.9 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **A: Base** | 407,625.8/s | — | 7.75 µs | — | 0.821 ms | — | 1.567 ms | — | 2.105 ms | — |
| **B: Borrowed Only** | 409,956.6/s | **`+2.51%` (4/5)** | 7.77 µs | **`-1.82%` (3/5)** | **0.792 ms** | `-0.57%` | **1.000 ms** | **`-40.43%` (4/5)** | **1.095 ms** | **`-51.23%`** |
| **C: Round Up Only** | **423,235.5/s** | `+0.74%` (3/5) | **7.63 µs** | `-1.49%` (3/5) | 0.803 ms | `-1.42%` | 1.125 ms | `-28.16%` (4/5) | 1.490 ms | `-29.22%` |
| **D: Head (`a2c7b0eb`)** | 401,389.1/s | `+1.34%` (3/5) | 7.70 µs | `+0.48%` (2/5) | 0.797 ms | **`-2.91%`** | 1.124 ms | `-2.34%` (3/5) | 2.062 ms | `-2.06%` |

- **Per-rep P99 / P99.9 (ms)**:
  - Rep 1: `A=1.033/1.475` | `B=1.115/1.342` | `C=1.028/1.279` | `D=1.124/1.675`
  - Rep 2: `A=1.038/1.219` | `B=1.000/1.081` | `C=1.971/2.236` | `D=1.014/27.446`
  - Rep 3: `A=1.567/6.753` | `B=0.933/1.095` | `C=1.125/2.303` | `D=1.794/2.202`
  - Rep 4: `A=1.635/2.105` | `B=0.932/1.027` | `C=1.169/1.490` | `D=1.343/2.062`
  - Rep 5: `A=1.879/2.588` | `B=1.083/1.177` | `C=1.120/1.473` | `D=1.002/1.162`
- **No reproduction & no structural shift**: The `+63.07%` P99 regression from `final-reg-60` did not reproduce; `Arm D` passed all acceptance thresholds (`+1.34%` TP, `+0.48%` CPU/put, `-2.34%` P99). `wal_pipeline` 5-run means across all 4 arms showed stable group-size distributions (`size 1`: `1439–1523`, `size 2`: `2654–2707`, `size 3–4`: `1493–1519`, `size 5–8`: `138–154`), `commit_groups` (`1005–1074`), `fdatasync_ns` (`111.8–117.1 ms`), and `fallback_out_of_order_count` (`6654–6749`), and `batch16-diag-8` showed no `mvcc_sequencer` lock-contention regression (`821.5w/162.1h` vs `844.9w/160.7h` ms).

## 6. Conclusions

1. **Borrowed `WalV8FrameJob` (`Arm C`) is the clearest win**: Eliminating the four `Arc` clones during frame job construction reduced `admit_frame_job_construct` CPU by `35.5%` on `w16-point-short` (`0.484 → 0.312 µs` in Full, `0.300 µs` in `Arm C`) and `33.8%` on `w32-point-short` (`0.512 → 0.339 µs` in Full, `0.333 µs` in `Arm C`), delivering `-1.46%` CPU/put (`5/5`) on `w16-point-short` and `+1.57%` throughput (`5/5`) with `-2.88%` P99 (`5/5`) on `w32-point-short`.
2. **Full E4 (`Arm D`) adds modest V8 gains**: On `w32-point-short`, `Arm D` achieves `+1.67%` throughput (`5/5`), `-0.52%` CPU/put (`5/5`), `-3.22%` P95, and `-1.31%` P99 (`4/5`). On `w16-point-short`, `Arm D` achieves `+0.22%` throughput (`4/5`) and `-1.22%` CPU/put (`4/5`).
3. **Lazy `WalV7BatchOperationHandle` (`Arm B`) has a small V8 effect and a measurable V7 CPU/put trade-off**: On V8, `Arm B` is near-neutral on `w16-point-short` (`-0.02%` TP, `-0.37%` CPU/put) and slightly positive on `w32-point-short` (`+0.31%` TP, `-0.06%` CPU/put). On V7 (`v7-reg-20`), throughput is flat (`+0.24%` / `+0.03%`), while CPU/put increases by `+1.29%` (`0/5`) on `v7-w16-point` and `+1.49%` (`0/5`) on `v7-batch16`, likely reflecting the larger inline `WalV7BatchOperationHandle` footprint when V7 pins buffers. Note that `size_of` and allocator count measurements were not collected because Lazy `Arc` is being reverted.
4. **Decision**: PR #680 reverts Lazy `WalV7BatchOperationHandle` and retains Borrowed `WalV8FrameJob` + power-of-two `round_up`. U4.6e micro-optimizations conclude here (skipping E2 resource charge precomputation) and proceed to final V7/V8 regression and RFC 034 acceptance.
