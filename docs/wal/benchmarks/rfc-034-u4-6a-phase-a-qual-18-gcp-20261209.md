# RFC 034 U4.6a: Phase A Instrumentation Qualification — 18-Run GCP Capture (2026-12-09)

- **PR**: #669 (`perf/rfc-034-u4-6a-producer-admission-attribution`)
- **Base (`main`)**: `112727adc2c5d4a1704a17ddb3bdb0f9dff874d4` (binary SHA-256 `48820694e03f7495a6940f2da185d4cc93f9bbbfbd8dc438cedf992d71766d43`)
- **Head (tested)**: `f47b196d235ffd6f1e8f1ddb6142905ad2c16b48` (binary SHA-256 `9210ddee2da0fd0f067c288163b271c145cdbab2e507b3b1a59d76a4afc45697`)
- **Local Result Archive**: `u46a-phase-a.tar.gz` (`4,818,695` bytes, SHA-256 `f51f33f234b7728241c6ac2ba7b1a494331b8414ee3e9fbb5dd889a0e`, verified OK)
- **Result**: `complete: true`, `18/18` planned runs completed (`remote-exit.json`: `failed: false`, `runs_started: 18`); **Phase A qualification gate failed** (stopped before Phase B, followed by isolating `CountingSystemAlloc` behind `--features bench-alloc`)

---

## 1. Environment & Qualification

- **Instance**: GCP `c4-standard-16-lssd` (`walbench-u46a`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`)
- **OS / Kernel**: Ubuntu 24.04.5 LTS, Linux `7.0.0-1021-gcp`
- **Storage**: 2 × 375 GiB Local NVMe SSDs in RAID0 (`/dev/md127`, 512K chunk, ext4 mounted at `/mnt/gcp-wal-bench` with `rw,relatime,discard,stripe=256`)
- **I/O Configuration (all runs)**: `wal_format_version=8`, `wal_io_mode=parallel`, `v8_data_backend=worker`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_fsync_mode=io_uring`, `wal_io_stable=true`

### SSD Qualification Gate (`Base Segment`, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` |
| --- | ---: | ---: | ---: | --- |
| `qual-w16` | 50,338.6 | 54.57 | 11,765 | `true` |
| `qual-w32` | 67,069.2 | 70.75 | 9,307 | `true` |

---

## 2. Phase A Gate Results (`worker_local` `short` `io_uring`, 3 Repetitions)

3 interleaved repetitions (rotated arm order) × 2 workloads (`w8-point`, `w16-point`) × 3 arms = **18 runs** (`num=100,000`, `value_size=1024`, `compaction=none`, `latency_sample_every=10`):

- **`arm_a_base_off`**: `main` (`112727ad`), diagnostics OFF
- **`arm_b_head_off`**: Head (`f47b196d`), diagnostics OFF
- **`arm_c_head_on`**: Head (`f47b196d`), diagnostics ON (`--wal-cpu-attribution-sample-every 16 --mutex-lock-sample-every 16 --alloc-sample-every 16`, `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`)

| Workload | Arm | Throughput (puts/s) | CPU/put (μs) | P99 (ms) | Gate Comparison | Throughput Δ | CPU/put Δ | Gate |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | --- |
| `w8-point` | `A: Base OFF` | 30,836.0 | 38.23 | 0.982 | — | — | — | — |
| `w8-point` | `B: Head OFF` | 31,305.8 | 39.21 | 0.977 | `B vs A` (limit: tp ≥ -2%, cpu ≤ +2%) | +4.03% | **+2.36%** | **FAIL** |
| `w8-point` | `C: Head ON` | 30,684.3 | 43.73 | 0.965 | `C vs B` (limit: tp ≥ -5%, cpu ≤ +5%) | -2.30% | **+12.27%** | **FAIL** |
| `w16-point` | `A: Base OFF` | 48,154.9 | 46.11 | 1.051 | — | — | — | — |
| `w16-point` | `B: Head OFF` | 50,576.8 | 47.49 | 0.958 | `B vs A` (limit: tp ≥ -2%, cpu ≤ +2%) | -0.84% | **+3.08%** | **FAIL** |
| `w16-point` | `C: Head ON` | 47,032.7 | 52.39 | 1.027 | `C vs B` (limit: tp ≥ -5%, cpu ≤ +5%) | **-6.20%** | **+10.28%** | **FAIL** |

> Note: `Throughput (puts/s)`, `CPU/put (μs)`, and `P99 (ms)` are 3-repetition arm medians, whereas `Throughput Δ` and `CPU/put Δ` are medians of the per-repetition paired changes (not ratios of the displayed arm medians):
> - `w8-point` `B vs A`: throughput `[+4.03%, +16.77%, -2.32%]` (median `+4.03%`), CPU/put `[+1.79%, +2.36%, +2.64%]` (median `+2.36%`)
> - `w8-point` `C vs B`: throughput `[-2.30%, -5.62%, +1.58%]` (median `-2.30%`), CPU/put `[+12.33%, +12.27%, +11.28%]` (median `+12.27%`)
> - `w16-point` `B vs A`: throughput `[+5.48%, -4.13%, -0.84%]` (median `-0.84%`), CPU/put `[+3.78%, +1.40%, +3.08%]` (median `+3.08%`)
> - `w16-point` `C vs B`: throughput `[-6.20%, +1.88%, -11.17%]` (median `-6.20%`), CPU/put `[+9.63%, +10.28%, +10.33%]` (median `+10.28%`)

### Root Cause of Qualification Failure

1. **`B vs A` (`Head OFF` vs `Base OFF`, +2.36% / +3.08% CPU/put)**: Installing `CountingSystemAlloc` as `#[global_allocator]` in `write-perf` (`--features bench`) inserts an atomic load on every `alloc`, `alloc_zeroed`, `dealloc`, and `realloc` even when disabled (`sample_every == 0`), alongside `mutex_diagnostics::lock` checks on `mvcc_sequencer`, `v8_coordinator_state_admission`, `v8_frontier_allocator_admission`, and `v8_ticket_resources_*`.
2. **`C vs B` (`Head ON` vs `Head OFF`, +10.28% / +12.27% CPU/put)**: `arm_c_head_on` enables `--wal-cpu-attribution-sample-every 16`, `--mutex-lock-sample-every 16`, `--alloc-sample-every 16`, and `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` simultaneously, so the `C vs B` CPU increase reflects their combined overhead rather than an isolated measurement of allocator sampling. As a likely contributor (hypothesis pending isolated measurement), `--alloc-sample-every 16` executes shared-shard atomic `fetch_add` on both `count` and `bytes` for ~`1.83M` `alloc + alloc_zeroed`, ~`1.33M` `dealloc`, and ~`198k` `realloc` calls per 100k puts (at least ~`6.7M` atomic RMWs per run for ~`3.35M` calls, before sampled timing counters using `Instant::now()` + `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` on 1/16 of calls).

---

## 3. Preliminary Producer Attribution (`arm_c_head_on`, 3-Rep Medians)

Although Phase B was halted (and ON-mode overhead did not pass the ≤ +5% gate), the 6 `arm_c_head_on` runs provide directional evidence of producer contention:

### Split Mutex Lock Diagnostics (per 100,000 Puts)

| Lock | `w8-point` Acq | `w8-point` Contended | `w8-point` Wait (ms) | `w8-point` Hold (ms) | `w16-point` Acq | `w16-point` Contended | `w16-point` Wait (ms) | `w16-point` Hold (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mvcc_sequencer` | 100,000 | **27,256** | **312.40** | **440.08** | 100,000 | **53,349** | **2,106.06** | **733.15** |
| `v8_coordinator_state_admission` | 100,000 | 5,969 | 35.47 | 128.72 | 100,000 | 10,208 | 114.46 | 176.80 |
| `reservation_owner_admission` | 100,000 | 2,528 | 11.63 | 114.33 | 100,000 | 4,583 | 19.36 | 124.72 |
| `resource_ledger_admission` | 100,000 | 0 | 11.66 | 34.86 | 100,000 | 0 | 12.84 | 37.39 |
| `v8_frontier_allocator_admission` | 100,000 | 80 | 7.58 | 34.44 | 100,000 | 176 | 8.74 | 56.79 |
| `v8_ticket_resources_producer` | 100,000 | 448 | 5.20 | 22.64 | 100,000 | 1,410 | 8.81 | 36.11 |
| `reservation_owner_retire` | 25,131 | 368 | 3.34 | 73.91 | 14,942 | 640 | 2.13 | 58.68 |
| `resource_ledger_retire` | 25,131 | 0 | 4.49 | 54.13 | 14,942 | 0 | 1.85 | 46.01 |
| `v8_ticket_resources_retire` | 50,262 | 32 | 2.05 | 16.20 | 29,884 | 256 | 1.75 | 27.35 |

### Sampled Point Producer CPU Sub-stages (Mean μs/put, 3-Rep Medians)

| Stage | `w8-point` CPU (μs) | `w8-point` Wall (μs) | `w16-point` CPU (μs) | `w16-point` Wall (μs) |
| --- | ---: | ---: | ---: | ---: |
| `input_build` | 0.65 | 0.65 | 0.84 | 0.84 |
| `preflight` | 0.44 | 0.44 | 0.53 | 0.52 |
| `point_buffer_preallocation` | 1.20 | 1.20 | 1.45 | 1.45 |
| `sequencer_wait` | 1.18 | 2.90 | 3.16 | 19.23 |
| `sequencer_hold` (total) | 6.83 | 7.09 | 8.91 | 10.15 |
| — `commit_setup` | 0.40 | 0.40 | 0.58 | 0.58 |
| — `admission` (total) | 5.37 | 5.62 | 6.89 | 8.06 |
| — — `admit_reserve_resources` | 1.02 | 1.01 | 1.14 | 1.20 |
| — — `admit_data_buffer_acquire` | 0.28 | 0.28 | 0.36 | 0.36 |
| — — `admit_coordinator_enter_and_alloc_lock` | 0.49 | 0.71 | 0.79 | 1.81 |
| — — `admit_register_callback` | 0.42 | 0.44 | 0.54 | 0.62 |
| — — `admit_ticket_publish_and_signal` | 0.58 | 0.58 | 0.67 | 0.68 |
| — — `admit_ticket_resources` | 0.00 | 0.00 | 0.00 | 0.00 |
| `frame_finish` | 11.78 | 15.50 | 11.13 | 18.10 |
| **`producer_total`** | **24.17** | **30.42** | **29.00** | **53.99** |

### Process-Wide Rust Global Allocator (`alloc_diagnostics`, `--alloc-sample-every 16`)

- `w8-point`: `18.25` `(alloc + alloc_zeroed)` / put, `1,324,976` deallocs, `198,240` reallocs, `1,340.2 ms` (`13.40 μs/put`) estimated allocator CPU (includes sampling/clock measurement overhead).
- `w16-point`: `18.47` `(alloc + alloc_zeroed)` / put, `1,346,407` deallocs, `198,440` reallocs, `1,577.9 ms` (`15.78 μs/put`) estimated allocator CPU (includes sampling/clock measurement overhead).

---

## 4. Follow-Up Action

- Moved `CountingSystemAlloc` and `alloc_diagnostics` behind a separate Cargo feature (`bench-alloc = ["bench"]`) so standard `--features bench` builds have zero global-allocator wrapper overhead on `OFF`/`ON` runs, while allocator diagnostics can be measured independently in a `bench-alloc` build.
- Next: re-run Phase A Qualification + Phase B (80-run) on `--features bench` (`--alloc-sample-every` omitted, separate `bench-alloc` arm if needed).

---

## 5. Retest on `d07b3785` (`--features bench`, No `bench-alloc`)

After isolating `CountingSystemAlloc` behind `bench-alloc` and landing the CodeRabbit review fixes in `d07b3785`, we re-ran the 18-run Phase A Qualification on `--features bench` with diagnostic code frozen (`--alloc-sample-every` omitted):

- **Base (`main`)**: `112727adc2c5d4a1704a17ddb3bdb0f9dff874d4` (`write-perf` SHA-256 `48820694e03f7495a6940f2da185d4cc93f9bbbfbd8dc438cedf992d71766d43`)
- **Head (`d07b3785`)**: `d07b37850c56022493c95ff2cc8a89dda513a81f` (`write-perf` SHA-256 `2788b25c9568c4518ac18c0872fa90413dd35df955e1158c630475707a2a300c`)
- **Instance & Storage**: GCP `c4-standard-16-lssd` (`walbench-u46a-retest`), 16 vCPUs (`Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`), Linux `7.0.0-1021-gcp`, 2 × 375 GiB Local NVMe SSDs in RAID0 (`/dev/md127`, 512K chunk, ext4 `rw,relatime,discard,stripe=256`).
- **Observed I/O Configuration (all runs)**: `wal_format_version=8`, `wal_io_mode=parallel`, `v8_data_backend=worker`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `wal_io_stable=true`.
- **Local Result Archive**: `u46a-phase-a-retest.tar.gz` (`5,495,140` bytes, SHA-256 `56c7a281581c0ab43d92b61c5124f330ed4031fa34b9d8957e9789b1a2928684`, verified OK). `summary.json` reports `complete: true` (`18/18`), `remote-exit.json` reports `failed: false` (`runs_started: 18`), and all temporary cloud resources (VM, boot disk, firewall rule, subnet, isolated VPC) were deleted and verified absent.

### SSD Qualification Gate (`Segment`, Unprofiled, `num=100,000`)

| Workload | Throughput (puts/s) | CPU/put (μs) | Syncs | `wal_io_stable` | Gate |
| --- | ---: | ---: | ---: | --- | --- |
| `qual-w16` | 52,725.2 | 55.43 | 11,897 | `true` | **PASS** (≥ 45,000) |
| `qual-w32` | 64,977.5 | 72.49 | 9,325 | `true` | **PASS** (≥ 58,000) |

### Phase A Gate Results (`--features bench`, `worker_local` `short` `event_driven` 5 μs `io_uring`, 3 Repetitions)

Arm C enables `--wal-cpu-attribution-sample-every 16 --mutex-lock-sample-every 16` and `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` (diagnostic only, not an unprofiled throughput score).

| Workload | Arm | Throughput (puts/s) | CPU/put (μs) | P99 (ms) | Gate Comparison | Throughput Δ | CPU/put Δ | Gate |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | --- |
| `w8-point` | `A: Base OFF` | 32,716.9 | 39.03 | 0.857 | — | — | — | — |
| `w8-point` | `B: Head OFF` | 32,678.5 | 38.91 | 0.810 | `B vs A` (limit: tp ≥ -2%, cpu ≤ +2%) | +1.66% | **-0.31%** | **PASS** |
| `w8-point` | `C: Head ON` | 32,142.5 | 42.61 | 0.838 | `C vs B` (limit: tp ≥ -5%, cpu ≤ +5%) | -1.64% | **+9.61%** | **FAIL** |
| `w16-point` | `A: Base OFF` | 51,728.0 | 46.85 | 0.930 | — | — | — | — |
| `w16-point` | `B: Head OFF` | 52,242.0 | 46.87 | 0.916 | `B vs A` (limit: tp ≥ -2%, cpu ≤ +2%) | +1.57% | **+0.31%** | **PASS** |
| `w16-point` | `C: Head ON` | 49,832.1 | 51.22 | 0.942 | `C vs B` (limit: tp ≥ -5%, cpu ≤ +5%) | -4.89% | **+9.47%** | **FAIL** |

> Per-repetition paired deltas (medians shown above):
> - `w8-point` `B vs A`: throughput `[+1.66%, -3.76%, +4.55%]` (median `+1.66%`), CPU/put `[+0.95%, -0.31%, -0.75%]` (median `-0.31%`)
> - `w8-point` `C vs B`: throughput `[-1.64%, +5.03%, -8.66%]` (median `-1.64%`), CPU/put `[+8.85%, +9.61%, +9.78%]` (median `+9.61%`)
> - `w16-point` `B vs A`: throughput `[+3.41%, -1.03%, +1.57%]` (median `+1.57%`), CPU/put `[+0.65%, -0.37%, +0.31%]` (median `+0.31%`)
> - `w16-point` `C vs B`: throughput `[-4.61%, -4.89%, -5.95%]` (median `-4.89%`), CPU/put `[+8.24%, +9.47%, +9.56%]` (median `+9.47%`)

### Clean `--features bench` Attribution (`arm_c_head_on`, 3-Rep Medians)

#### Split Mutex Lock Diagnostics (per 100,000 Puts)

| Lock | `w8-point` Acq | `w8-point` Contended | `w8-point` Wait (ms) | `w8-point` Hold (ms) | `w16-point` Acq | `w16-point` Contended | `w16-point` Wait (ms) | `w16-point` Hold (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mvcc_sequencer` | 100,000 | **28,953** | **314.70** | **453.62** | 100,000 | **54,551** | **2,310.38** | **765.47** |
| `v8_coordinator_state_admission` | 100,000 | 5,473 | 42.06 | 132.86 | 100,000 | 10,432 | 119.86 | 186.03 |
| `reservation_owner_admission` | 100,000 | 2,448 | 10.72 | 109.51 | 100,000 | 4,935 | 20.27 | 122.71 |
| `resource_ledger_admission` | 100,490 | 0 | 11.96 | 39.02 | 100,450 | 0 | 12.09 | 40.58 |
| `v8_frontier_allocator_admission` | 100,000 | 112 | 6.27 | 38.92 | 100,000 | 144 | 8.32 | 60.10 |
| `v8_ticket_resources_producer` | 100,000 | 304 | 5.50 | 23.27 | 100,000 | 1,394 | 10.59 | 36.53 |
| `reservation_owner_retire` | 25,262 | 400 | 17.21 | 72.08 | 15,108 | 944 | 3.44 | 58.55 |
| `resource_ledger_retire` | 25,262 | 0 | 3.12 | 53.07 | 15,108 | 0 | 1.72 | 45.34 |
| `v8_ticket_resources_retire` | 50,524 | 32 | 2.27 | 12.50 | 30,216 | 240 | 2.14 | 21.42 |

#### Sampled Point Producer CPU Sub-stages (Mean μs/put, 3-Rep Medians)

| Stage | `w8-point` CPU (μs) | `w8-point` Wall (μs) | `w16-point` CPU (μs) | `w16-point` Wall (μs) |
| --- | ---: | ---: | ---: | ---: |
| `input_build` | 0.49 | 0.49 | 0.66 | 0.66 |
| `preflight` | 0.42 | 0.42 | 0.52 | 0.52 |
| `point_buffer_preallocation` | 1.16 | 1.15 | 1.44 | 1.43 |
| `sequencer_wait` | 1.30 | 3.28 | 3.32 | 21.73 |
| `sequencer_hold` (total) | 7.12 | 7.41 | 9.43 | 10.68 |
| — `commit_setup` | 0.45 | 0.45 | 0.61 | 0.62 |
| — `admission` (total) | 5.58 | 5.86 | 7.36 | 8.52 |
| — — `admit_reserve_resources` | 1.12 | 1.12 | 1.49 | 1.55 |
| — — `admit_data_buffer_acquire` | 0.29 | 0.28 | 0.37 | 0.37 |
| — — `admit_coordinator_enter_and_alloc_lock` | 0.51 | 0.75 | 0.85 | 1.88 |
| — — `admit_register_callback` | 0.45 | 0.48 | 0.57 | 0.64 |
| — — `admit_ticket_publish_and_signal` | 0.58 | 0.58 | 0.67 | 0.68 |
| — — `admit_ticket_resources` | 0.00 | 0.00 | 0.00 | 0.00 |
| `frame_finish` | 11.30 | 14.86 | 10.86 | 18.40 |
| **`producer_total`** | **23.79** | **30.05** | **29.22** | **56.55** |

### Findings & Next Steps

1. **`B vs A` OFF-mode overhead is fixed**: isolating `CountingSystemAlloc` behind `bench-alloc` reduced `B vs A` CPU/put Δ from `+2.36% / +3.08%` to `-0.31% / +0.31%`, passing the `≤ +2%` gate on both workloads.
2. **`C vs B` ON-mode overhead remains `+9.61% / +9.47%` CPU/put at `sample_every=16`**: even with `alloc_diagnostics` completely excluded, combining `--wal-cpu-attribution-sample-every 16` (including 6 nested `AdmissionSubstageScope` `Instant` + `CLOCK_THREAD_CPUTIME_ID` pairs per sampled put), `--mutex-lock-sample-every 16` across 6+ producer locks, and `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` exceeds the `+5%` gate, so Phase B was halted.
3. **Consistent directional producer-contention signal without allocator wrapper overhead**: `mvcc_sequencer` exhibits **29.0%** contention at `w8-point` (`314.70 ms` wait) and **54.6%** contention at `w16-point` (`2,310.38 ms` wait, `21.73 μs` wall wait), with `admission` accounting for **79.8%** (`8.52 / 10.68 μs`) of `sequencer_hold`. This is directional attribution only: because ON-mode overhead did not pass the `≤ +5%` gate, it does not constitute formal ON-gate-qualified proof or imply `mvcc_sequencer` is the sole or final bottleneck.
4. **Next**: conclude U4.6a diagnostics (skipping Phase A3 and the 80-run Phase B) and merge PR #669 with diagnostics retained (production default remains `Segment`). Proceed to **U4.6b** (off-sequencer resource reservation and `DATA` buffer acquire, keeping ticket and `commit_ts` assignment inside the sequencer), and defer Global Allocator A/B to a standalone follow-up.
