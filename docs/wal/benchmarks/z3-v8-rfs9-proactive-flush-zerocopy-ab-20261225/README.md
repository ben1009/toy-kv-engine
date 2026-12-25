# Z3 Single-SSD A/B/C Verification: RFS9 vs RFS8 (PR #861)

Same-host 30-run counterbalanced A/B/C verification comparing:
- **Arm A (RFS8 baseline)**: `36b9420a30b3058e13bfa3a85b1074300bbad237` (pre-#861 `main`, zero-env default)
- **Arm B (RFS9 zero-env default)**: `c70c209eef5410c5f8fc80f62cff4fe3105c1be5` (PR #861 merged, proactive flush + `ArchiveTransferMode::Auto` [`FICLONE` with copy fallback] + V8 `write_batch` auto-rotation)
- **Arm C (RFS9 + `hard_link`)**: `c70c209eef5410c5f8fc80f62cff4fe3105c1be5` with `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`

All runs executed on a single NVMe Local SSD (`/dev/nvme1n1`, `ext4`, `rw,noatime`) on a GCP `z3-highmem-16-highlssd` host in `us-east1-b` (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs pinned, Linux `7.0.0-1022-gcp`, 125.8 GiB RAM, `rustc 1.102.0-nightly (75a3786af 2026-11-30)`), using 512 MiB WAL segments, 512 MiB target SST size, C512, 8 Tokio workers, `memtable_limit=8`, and `compaction=none`.

> **Verdict — Do Not Treat RFS9 (`c70c209e`) as a Performance Win Yet:** This benchmark uncovered a **1-line synchronous-archive fallback bug** introduced by the interaction of RFS9c (`RotationRequired` mapped in `Wal::v7_capacity_failure`) with `rotate_after_wal_full` (`kv-engine/src/lsm_storage.rs:22204`). Across **37 of 44** diagnostic/sustained rotations on Arms B and C, rotations fell back to synchronous `run_pitr_maintenance` holding `pitr_barrier_lock` for 2.6–3.9 s instead of enqueuing onto `v8-pitr-archive`. When `hard_link` **did** run on the asynchronous live-verified path, archive time dropped **20%–30%** vs RFS8 (`467–536 ms` vs `624–685 ms` on `1 KiB`; `548–559 ms` vs `700–742 ms` on `256 B`).

## Summary of Formal Results (Suite A, 10s steady, `--no-default-features`, 3 counterbalanced reps)

| Metric | 1 KiB A (RFS8) | 1 KiB B (RFS9) | 1 KiB C (`hard_link`) | 256 B A (RFS8) | 256 B B (RFS9) | 256 B C (`hard_link`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS (mean) | **192,366** | 125,132 (−34.95%, 0/3) | 124,140 (−35.47%, 0/3) | **256,945** | 217,291 (−15.43%, 0/3) | 231,045 (−10.08%, 0/3) |
| P99 latency (ms) | 8.03 | **4.94** (−38.53%, 3/3) | 5.71 (−28.98%, 3/3) | 3.96 | 3.97 (+0.40%, 2/3) | **3.78** (−4.51%, 3/3) |
| P99.9 latency (ms) | **84.14** | 225.22 (+167.66%, 0/3) | 130.48 (+55.08%, 0/3) | **5.94** | 7.18 (+20.90%, 0/3) | 7.67 (+29.10%, 0/3) |
| Max latency (ms) | **663.74** | 4,527.31 (+582.09%, 0/3) | 5,586.29 (+741.64%, 0/3) | **148.14** | 3,921.26 (+2,547.05%, 0/3) | 2,987.78 (+1,916.91%, 0/3) |
| Drain elapsed (ms) | **3.46** | 3,502.25 (0/3) | 3,458.99 (0/3) | **2.31** | 2,322.97 (0/3) | 1,711.76 (1/3) |
| Peak RSS (MiB) | 2,129.51 | 1,998.90 (−6.13%, 2/3) | **1,960.95** (−7.92%, 3/3) | 2,826.79 | 2,293.51 (−18.87%, 3/3) | **2,107.43** (−25.45%, 3/3) |
| Device write BW (MiB/s) | **901.38** | 572.79 (−36.45%, 0/3) | 542.78 (−39.78%, 0/3) | **385.91** | 335.66 (−13.02%, 0/3) | 304.06 (−21.21%, 0/3) |
| Device avg QD | **5.37** | 16.47 (+206.91%, 0/3) | 17.26 (+221.63%, 0/3) | **2.34** | 9.18 (+292.07%, 0/3) | 6.12 (+161.53%, 1/3) |
| `v8-pitr-archive` CPU (%) | 34.27% | 0.00% | 0.00% | 26.06% | 9.32% | 10.03% |
| Tokio workers CPU sum (%) | 570.80% | 433.71% | 422.11% | 646.40% | 714.55% | 708.41% |

> **Measurement-window note:** TPS and latency cover the 10s steady window (`elapsed_s`). `Device write BW` and `Device avg QD` cover full child-process wall time (`wall_s`, including warmup and drain). `Peak RSS` is from `os.wait4()`. Thread CPU percentages come from a separate snapshot window (`ticks0 = 0` for lazily spawned threads).

## Diagnostic Results (Suite B, 10s, `--features bench`, `n=1`)

| Metric | 1 KiB A | 1 KiB B | 1 KiB C | 256 B A | 256 B B | 256 B C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS | **185,844** | 129,003 | 122,166 | **232,941** | 195,422 | 141,938 |
| P99 (ms) | 7.60 | 5.21 | **4.74** | 4.18 | **3.93** | 4.23 |
| P99.9 (ms) | **63.10** | 71.96 | 171.43 | **5.97** | 7.15 | 7.20 |
| Max (ms) | **646.54** | 3,823.50 | 5,523.62 | **129.67** | 7,172.80 | 3,892.20 |
| Drain elapsed (ms) | **3.00** | 1,329.28 | 3,291.69 | **1.88** | 2,035.16 | 8.21 |
| `v8-pitr-archive` CPU (%) | 35.42% | 0.00% | 0.00% | 28.10% | 9.45% | 0.00% |
| `kv-background-r` CPU (%) | 0.00% | 49.80% | 49.28% | — | — | — |
| Rotations (`async=True / False`) | **5T / 0F** | 0T / 3F | 0T / 3F | **3T / 0F** | 1T / 2F | 0T / 2F |
| `pitr_barrier_lock_wait` count | **5** | 521 | 1,029 | **3** | 519 | 515 |
| `pitr_barrier_lock_wait` max (ms) | **0.000** | 3,816.624 | 5,493.658 | **0.000** | 3,699.001 | 3,885.522 |
| `pitr_archive_total` (ms / count) | 3,549.9 (6) | 7,152.3 (4) | 7,526.8 (4) | 2,157.4 (3) | 5,589.9 (3) | 6,977.6 (2) |
| `archive_read_source` (ms) | **63.3** | 2,186.0 | 2,157.5 | **96.7** | 1,479.6 | 1,439.9 |
| `archive_verify_objects` (ms) | **87.2** | 4,007.2 | 4,590.8 | **153.8** | 3,094.9 | 4,790.9 |
| `archive_stage_and_sync` (ms) | 3,399.2 | 924.0 | 744.4 | 1,906.8 | 995.2 | 707.2 |
| `flush_build_sst` (ms / count) | 2,869.2 (4) | 2,871.9 (4) | 2,732.6 (4) | 0.0 (0) | 1,657.0 (2) | 712.8 (1) |
| `flush_wait_state_lock` max (ms) | 0.297 | 0.437 | 0.437 | 0.000 | 0.545 | 0.000 |
| `flush_wait_flush_lock` max (ms) | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |

## Sustained 30s Diagnostic Results (Suite C, `--features bench`, Arms B & C)

| Metric | 1 KiB B (RFS9) | 1 KiB C (`hard_link`) | 256 B B (RFS9) | 256 B C (`hard_link`) |
| --- | ---: | ---: | ---: | ---: |
| TPS | 103,710 | 111,967 | 180,013 | 192,928 |
| P99 (ms) | 4.92 | 4.93 | 4.29 | 5.22 |
| P99.9 (ms) | 133.80 | 88.15 | 8.84 | 13.67 |
| Max (ms) | 5,531.47 | 3,918.75 | 4,171.44 | 4,222.15 |
| Drain elapsed (ms) | 1,902.77 | 1,663.09 | 2,994.54 | 1,053.18 |
| Peak RSS (MiB) | 2,492.29 | 2,502.17 | 2,775.34 | 2,756.56 |
| Device write BW (MiB/s) | 568.38 | 562.36 | 344.93 | 363.82 |
| Device avg QD | 20.67 | 16.76 | 9.72 | 14.72 |
| `v8-pitr-archive` CPU (%) | 0.00% | 2.30% | 2.95% | 2.35% |
| `kv-background-r` CPU (%) | 56.73% | 49.09% | 18.68% | 17.89% |
| Rotations (`async=True / False`) | 0T / 9F | 2T / 8F | 2T / 5F | 2T / 5F |
| `pitr_barrier_lock_wait` (count / max ms) | 2,072 / 5,587.7 | 2,069 / 5,682.6 | 1,546 / 7,383.6 | 529 / 7,578.5 |
| `pitr_archive_total` (ms / count) | 22,691.9 (10) | 21,107.2 (11) | 16,666.7 (7) | 18,551.3 (7) |
| `archive_read_source` (ms) | 6,361.9 | 5,667.1 | 3,485.0 | 3,747.8 |
| `archive_verify_objects` (ms) | 13,161.1 | 11,894.0 | 10,417.3 | 12,252.7 |
| `archive_stage_and_sync` (ms) | 3,031.0 | 3,423.6 | 2,684.9 | 2,457.3 |
| `flush_build_sst` (ms / count) | 6,451.4 (9) | 7,268.8 (10) | 4,894.9 (6) | 5,437.3 (7) |

## Suite D: `batch64_t16_512m` (Arm B, `--no-default-features`, 768,000 ops, 512 MiB segment)

Unlike Issue #767 (#860) where `--pitr-max-segment-bytes 536870912` failed with `v8 WAL segment rotation required before retrying batch`, both runs completed cleanly on RFS9 (though throttled by the same synchronous fallback bug on segment rotation):

| Run ID | TPS | Avg (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | CPU/op (µs) | Peak RSS (MiB) | Dev BW (MiB/s) | Dev Avg QD | Wall (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch_batch64_t16_512m_b_r1` | 599,757.5 | 1.90 | 1.70 | 630.95 | 631.10 | 6.484 | 1,014.46 | 767.89 | 5.81 | 2.42 |
| `batch_batch64_t16_512m_b_r2` | 596,185.1 | 1.41 | 4.11 | 6.41 | 636.09 | 6.456 | 1,014.44 | 765.97 | 5.86 | 2.42 |

## Root Cause of the RFS9 Regression (1-Line Bug)

1. PR #861 (RFS9c) mapped `WalV8LeaderCapacityError::RotationRequired -> Some(WalV7CapacityFailure::SegmentRotation)` in `kv-engine/src/wal.rs`.
2. Concurrent writers in `kv-engine/src/lsm_storage/native_write.rs` (lines `491`, `719`, `847`, `945`, `1099`, `1312`) call `retry_after_capacity_error_admitted(...)` (`kv-engine/src/lsm_storage.rs:21727`), which passes `allow_lifecycle_closing = true` into `rotate_after_wal_full(...)`.
3. Inside `rotate_after_wal_full` (`kv-engine/src/lsm_storage.rs:22204`):
   ```rust
   if v8_async_archive_enabled_from_env() && !allow_lifecycle_closing {
       let _ = engine.rotate_v8_active_segment_async(Some(expected_memtable), None, true)
   } else {
       engine.run_pitr_maintenance(seg_id) // synchronous, verified_live_v8 = None
   }
   ```
   Because `allow_lifecycle_closing` is `true` even on a fully open engine, **37/44** rotations on Arms B and C (vs **0/8** on Arm A) bypassed `rotate_v8_active_segment_async` and ran synchronous `run_pitr_maintenance` on `kv-background-r` (3× full SHA-256 = `2.6–3.9 s/seg` vs `0.47–0.75 s/seg` async) while holding `pitr_barrier_lock` and stalling all 512 writers (515–2,072 barrier waiters, `max = 3.7–7.6 s`).

### Positive Signal Once Async Path Runs (`archive_async_enqueued = True`)

On the rotations that **did** take the asynchronous live-verified path (`v8-pitr-archive`):

| Arm / Cell | Run & Segment | `archive_clipped_ms` | `admission_stopped_clipped_ms` |
| --- | --- | ---: | ---: |
| A (RFS8 copy, `1 KiB`) | `diag_c512_1k_512m_a_r1` seg 3–7 (5 segs) | **624.25–684.96 ms** | 55.63–58.84 ms |
| C (RFS9 `hard_link`, `1 KiB`) | `sustained30_c512_1k_512m_c_r1` seg 3, 10 | **466.79 ms, 535.81 ms** (−20% to −30%) | 161.64 ms, 62.55 ms |
| A (RFS8 copy, `256 B`) | `diag_c512_256b_512m_a_r1` seg 2–4 (3 segs) | **699.65–741.78 ms** | 115.96–124.64 ms |
| B (RFS9 `auto`/ext4, `256 B`) | `diag`/`sustained30` seg 2, 2, 4 | **690.38–754.61 ms** | 128.18–130.53 ms |
| C (RFS9 `hard_link`, `256 B`) | `sustained30_c512_256b_512m_c_r1` seg 2, 7 | **558.80 ms, 547.95 ms** (−22% to −25%) | 127.68 ms, 138.32 ms |

## Recommended Next Step (RFS9.1)

Change `kv-engine/src/lsm_storage.rs:22204` from:
```rust
if v8_async_archive_enabled_from_env() && !allow_lifecycle_closing {
```
to:
```rust
if v8_async_archive_enabled_from_env() && self.lifecycle.ensure_open().is_ok() {
```
(add a regression unit test confirming `retry_after_capacity_error_admitted` on an open V8 PITR engine enqueues onto `pitr_archive_worker` instead of running synchronous `run_pitr_maintenance`), then re-run this exact 30-run Z3 A/B/C verification.

## Artifacts & Verification

- `run_rfs9_ab_z3.py` — executed 30-run benchmark runner (LF line endings)
- `runs.csv` — all 30 run records (LF line endings, `cr_count=0`)
- `rotation_events.csv` — all 52 rotation events (8 Arm A, 22 Arm B, 22 Arm C; LF line endings, `cr_count=0`)
- `builds.json` — exact checkout SHAs and binary SHA-256s
- `summary.json` — `complete: true`, `planned_runs: 30`, `completed_runs: 30`
- Local retained archive SHA-256: `737cf52c17cedb88377a99bad1b3854f9671a7822739ed9ac07fcd0c5d68ad95`
- GCP teardown verified clean: `instances=[]`, `disks=[]`, only 4 default firewall rules, `subnets=[]`, `networks=[]`
