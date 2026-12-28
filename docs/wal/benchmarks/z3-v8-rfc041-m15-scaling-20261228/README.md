# RFC 041 M1.5 Single-SSD Z3 Scaling Benchmark

**Verdict: `B/A = 1.1235×–1.1872×` (below the 1.2× M1.5 gate), but two major confounds prevent concluding that the Shared Sequencer / Ledger / Publication architecture has hit its scaling ceiling.**
`C/B = 0.9758×–1.0148×` shows no gain from doubling total window, and P99 regressed in 12/12 pairs while median latency improved. Fix the bypassed `P=4` preparation semaphore first before redesigning Sequencer, Ledger, or Publication.

> **Primary confound — multi-lane bypassed the `P=4` preparation semaphore:** In `3e4d255c`, single-lane acquires `mvcc.v8_native_preparation_permit().await?` (`kv-engine/src/lsm_storage/native_write.rs:315`), whereas multi-lane enters `mvcc.write_v8_multi_lane_point_async` (`native_write.rs:596`, `kv-engine/src/mvcc.rs:3328`) directly after acquiring lane credit without acquiring the semaphore. The runner validated the *configured* `v8_native_prep_permits == 4`, not runtime enforcement; Arms B and C therefore ran with unbounded preparation concurrency (analogous to the earlier #872 `P=4 → P=16` lock contention and tail-latency regression).
>
> **Secondary confound — incremental `.seal` mismatch:** Arm A (`L=1`) runs background incremental `.seal` threads (`v8-inc-seal` + `v8-inc-seal-aux` = **12.24%** of process `perf` self samples), whereas M1 multi-lane (Arms B and C) does not yet enable incremental `.seal` (**0.00%**). Do not treat `B/A` as a `.seal`- or `P`-matched scaling speedup.

## Experimental Matrix

Single clean Release binary built from `main` commit `3e4d255ca22ab5686bdb590d45b71ef8f1983db3` (`--no-default-features --locked --release`, zero source patches, binary SHA-256 `25cd4499618780e1b223247c4819f4945795a277db1304e7cb7e6eb60c0ff35e`).

| Arm | Lanes (`L`) | `W` / Lane | Total `W` | Configured `P` | Effective `P` | Incremental `.seal` | `v8_header_flags` | `v8_data_backend` |
|---|---:|---:|---:|---:|---|---|---:|---|
| **A** | 1 | 512 | 512 | 4 | `4` | On | `1` (`PACKED_DATA`) | `worker` |
| **B** | 2 | 256 | 512 | 4 | Unbounded (bypassed) | Off | `3` (`PACKED_DATA \| MULTI_LANE`) | `worker` |
| **C** | 2 | 512 | 1024 | 4 | Unbounded (bypassed) | Off | `3` (`PACKED_DATA \| MULTI_LANE`) | `worker` |

- **Release suite (36 runs):** 4 counterbalanced rounds (`[A,B,C]`, `[B,C,A]`, `[C,A,B]`, `[A,C,B]`) × 3 concurrency levels (`C512`, `C1024`, `C2048`), 2 s steady measurement window, no warmup, 1 KiB values, 12 Tokio workers, 1 GiB segment / 2 GiB target SST (zero rotations), `latency-sample-every = 10`, CPUs 0–15.
- **Diagnostic perf suite (3 runs):** `perf_c1024_{A,B,C}` (`cpu-clock:u`, `-F 397`, `--call-graph dwarf,8192`, 1.4 s attach). Diagnostic runs are excluded from throughput scores.

## Release Results (4-Round Means)

All figures below are arithmetic means recomputed from [runs.csv](runs.csv). Latencies average per-run sampled percentiles.

| Concurrency | Arm | TPS Mean (min–max) | P50 / P99 / P99.9 / Max (ms) | Process µs/op | Peak RSS (MiB) | Workers CPU | Tokio CPU | Total CPU |
|---:|---|---:|---|---:|---:|---:|---:|---:|
| **C512** | **A** | 306,574.5 (298,911.8–309,637.5) | 1.656 / 2.656 / 3.427 / 4.290 | 34.97 | 823.54 | 92.20% (1) | 838.09% | 1070.46% |
| **C512** | **B** | 350,104.9 (347,390.2–352,468.9) | 1.237 / 4.190 / 5.255 / 7.142 | 29.79 | 860.97 | 165.78% (2) | 849.32% | 1033.16% |
| **C512** | **C** | 345,323.8 (344,600.0–345,668.5) | 1.251 / 4.311 / 5.498 / 7.253 | 30.17 | 849.37 | 165.40% (2) | 850.65% | 1034.12% |
| **C1024** | **A** | 309,040.1 (306,944.8–311,430.7) | 3.251 / 4.902 / 5.907 / 7.100 | 36.84 | 835.85 | 90.80% (1) | 906.88% | 1135.98% |
| **C1024** | **B** | 347,192.2 (342,564.9–354,495.0) | 2.582 / 6.844 / 7.789 / 9.108 | 29.88 | 857.74 | 166.06% (2) | 844.59% | 1028.24% |
| **C1024** | **C** | 352,326.6 (344,545.3–358,338.4) | 2.534 / 6.799 / 7.781 / 9.800 | 29.41 | 870.82 | 164.85% (2) | 844.97% | 1026.80% |
| **C2048** | **A** | 296,241.5 (291,040.6–307,632.2) | 6.862 / 8.580 / 9.584 / 10.750 | 38.21 | 809.74 | 91.10% (1) | 902.61% | 1128.74% |
| **C2048** | **B** | 351,683.8 (349,492.7–353,885.5) | 5.705 / 9.585 / 11.445 / 15.254 | 29.25 | 876.90 | 164.59% (2) | 837.73% | 1019.60% |
| **C2048** | **C** | 343,157.3 (341,521.5–345,761.5) | 5.839 / 9.640 / 11.161 / 14.036 | 29.64 | 856.71 | 163.79% (2) | 827.82% | 1008.27% |

### Paired Ratios and Win Rates

| Concurrency | `B/A` | `B > A` | `C/B` | `C > B` | `C/A` |
|---:|---:|---:|---:|---:|---:|
| **C512** | **1.1420× (+14.20%)** | 4/4 | 0.9863× (−1.37%) | 0/4 | 1.1264× (+12.64%) |
| **C1024** | **1.1235× (+12.35%)** | 4/4 | 1.0148× (+1.48%) | 3/4 | 1.1401× (+14.01%) |
| **C2048** | **1.1872× (+18.72%)** | 4/4 | 0.9758× (−2.42%) | 0/4 | 1.1584× (+15.84%) |

Per-round TPS (`B/A` / `C/B`):
- **C512:** r1 `308,448.2 → 348,987.3` (`1.1314×`) / `345,668.5` (`0.9905×`); r2 `309,637.5 → 351,573.2` (`1.1354×`) / `344,600.0` (`0.9802×`); r3 `298,911.8 → 347,390.2` (`1.1622×`) / `345,515.9` (`0.9946×`); r4 `309,300.7 → 352,468.9` (`1.1396×`) / `345,511.0` (`0.9803×`).
- **C1024:** r1 `309,604.0 → 342,564.9` (`1.1065×`) / `349,730.5` (`1.0209×`); r2 `308,181.1 → 354,495.0` (`1.1503×`) / `358,338.4` (`1.0108×`); r3 `311,430.7 → 345,771.0` (`1.1103×`) / `344,545.3` (`0.9965×`); r4 `306,944.8 → 345,937.8` (`1.1270×`) / `356,692.2` (`1.0311×`).
- **C2048:** r1 `291,040.6 → 353,122.4` (`1.2133×`) / `343,451.0` (`0.9726×`); r2 `307,632.2 → 353,885.5` (`1.1504×`) / `341,895.0` (`0.9661×`); r3 `293,689.8 → 350,234.8` (`1.1925×`) / `345,761.5` (`0.9872×`); r4 `292,603.4 → 349,492.7` (`1.1944×`) / `341,521.5` (`0.9772×`).

Latency split: in Arms B and C, median latency **improved** (e.g. C512 P50 `1.656 → 1.237 ms`), while tail latency **regressed** (C512 P99 `2.656 → 4.190 ms`, P99.9 `3.427 → 5.255 ms`), consistent with shared lock and publication-queue jitter.

## Diagnostic `perf` Attribution (C1024)

Structured self-sample data is archived in [perf_self.json](perf_self.json) (0 lost samples in all three captures). Diagnostic run throughput (not unprofiled scores): A `292,371.9`, B `329,156.8`, C `332,099.3` TPS.

In the uninstrumented Release `/proc` snapshots, both `wal-io-worker` threads are unsaturated (~82–83% CPU each in B and C). In the separate diagnostic `perf` captures (`cpu-clock:u`), `wal-io-worker` accounts for **13.23%–13.30%** and `tokio-rt-worker` accounts for **86.77%–86.91%** of sampled user-space CPU in B and C. These self-sample counts confirm elevated shared-path contention in B/C, **but do not isolate which specific lock is primary** (and direct NVMe saturation metrics were not collected in this run). Do not treat these samples alone as proof that Shared Sequencer, Ledger, or Publication architecture must be redesigned before enforcing `P`.

| Category / Symbol (process self%) | A (`L=1`) | B (`L=2, W256`) | C (`L=2, W512`) |
|---|---:|---:|---:|
| `v8-inc-seal` + `v8-inc-seal-aux` (all symbols) | 12.24% | 0.00% | 0.00% |
| `tokio-rt-worker` total | 79.50% | 86.77% | 86.91% |
| `wal-io-worker` total | 7.47% | 13.23% | 13.30% |
| `parking_lot::raw_mutex::RawMutex::lock_slow` (tokio) | 5.79% | 5.72% | 5.89% |
| `parking_lot::raw_mutex::RawMutex::unlock_slow` (tokio) | 0.40% | 0.80% | 0.87% |
| `crossbeam_skiplist::base::SkipList` (all methods, tokio) | 4.05% | 5.80% | 5.55% |
| `InlineOrDetach` (tokio, excluding `drop_glue`) | 2.48% | 4.39% | 5.03% |
| `LsmMvccInner::publish_commit_ts_async` (tokio) | 1.38% | 1.89% | 2.60% |
| `tokio::sync::notify::NotifiedProject::poll_notified` (tokio) | 1.36% | 2.31% | 2.73% |
| `std::sys::sync::mutex::futex::Mutex::lock_contended` (tokio) | 0.62% | 1.38% | 1.58% |
| `WalV7ResourceLedger` (`reserve_batch_charge` + `reserve_with_priority`, tokio) | 1.32% | 1.73% | 1.89% |

## Next Steps

1. **Do not redesign Sequencer, Ledger, or Publication yet.** Restore the global preparation semaphore on the multi-lane async write path (`write_v8_multi_lane_point_async`): acquire the permit after lane credit and release it immediately after admission, matching the single-lane lifetime.
2. Run a controlled follow-up A/B on Z3 comparing:
   - **A:** `L=1`, `W=512`, `P=4`
   - **B:** `L=2`, `W=256`/lane, `P=unbounded` (current bypassed path)
   - **C:** `L=2`, `W=256`/lane, `P=4`
   - **D:** `L=2`, `W=256`/lane, `P=6`
   - **E:** `L=2`, `W=256`/lane, `P=8`
   Measure TPS, P99, `write_lock` wait time, per-lane inflight depth, worker CPU, and publication wait (and match `.seal` state if comparing `L=1` vs `L=2` directly).

## Reproduction, Verification, and Cleanup

- **Artifacts:** [plan.json](plan.json), [run_m15_z3.py](run_m15_z3.py), [builds.json](builds.json), [host-metadata.json](host-metadata.json), [runs.csv](runs.csv), [perf_self.json](perf_self.json), [summary.json](summary.json), [remote-exit.json](remote-exit.json).
- **Host & storage:** GCP `z3-highmem-16-highlssd` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs, CPUs 0–15), kernel `7.0.0-1022-gcp`, `rustc 1.101.0`, single Local SSD `/dev/nvme1n1` (`ext4 rw,noatime`).
- **Verification:** `summary.json` reports `complete: true` (`39/39`), `remote-exit.json` reports `failed: false` (`runs_started: 39`), and every run's `result.json` + `run-metadata.json` passed `rc == 0` and parameter/flag assertions. Note that `wal_file_count = 0` in `runs.csv` is an artifact of the archived `run_m15_z3.py` scanning `db_dir` rather than `db_dir / "wal_async_point"` (kept frozen as executed for provenance; will be fixed in the follow-up `P`-enforced runner), while every run recorded `wal_rotation_retry_count = 0`. Raw archive and checksum remain off-repo under `bench-results/m15-z3-20261228/` (`m15-z3.tgz: OK`, SHA-256 `fea28e77b3f65ee67383c5ae22e83e311ffa31fe11721186864da57b49a55985`).
- **Cloud lifecycle & teardown:** VM apply started `2026-12-28T14:03:17Z`, destroy finished `2026-12-28T14:14:30Z` (11 min 13 s, 60-minute lifetime and $2 estimated-spend guard). Terraform destroyed all 5 resources; explicit `gcloud` inventory checks confirmed absence of instances, disks, firewall rules, networks, subnets, and routes. Actual GCP billing was not measured.
