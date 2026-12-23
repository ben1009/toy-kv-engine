# Z3 Single-SSD Sustained-Write Rotation / Flush / PITR Stall Attribution

Date: 2026-12-23
Source commit: `a0c40349e6ad06fb879ad1a2247d0ec2d9313fa6` (PR #839, clean checkout, zero source patches, zero `TOYKV_*` environment overrides)

## Executive Summary

Under zero-env production defaults on a single GCP Z3 NVMe Local SSD (`512 MiB` PITR V8 segment, `512 MiB` target SST size, `10s` steady-state measurement window after `2s` warmup), **stop-the-world PITR admission stalls consume 54.7%–57.3% of the entire 10-second measurement window** across every diagnostic run:

- **`1 KiB` Point (`C128` and `C512`, `512 MiB` segments)**: each rotation stops admission for **`3.88–3.97 s`**, split almost evenly between:
  - `v8_seal_prepare`: **`2.10–2.18 s`** (~55% of `seal_total`)
  - `v8_seal_install_successor`: **`1.73–1.79 s`** (~45% of `seal_total`)
  - All other seal sub-phases combined (`sync_wal`, `persist_active_boundary`, `wait_segments_lock`, `wait_state_lock`, `wait_active_memtable_lock`, `persist_started`, `install_sidecar`, `persist_sealed`): **`< 8 ms`** per rotation.
- **`256 B` Point (`C512`, `512 MiB` segments)**: because 4 KiB page packing fits more tickets per `512 MiB` segment, a single rotation stops admission for **`5.47–5.66 s`**:
  - `v8_seal_prepare`: **`2.83–2.97 s`** (~52% of `seal_total`)
  - `v8_seal_install_successor`: **`2.59–2.64 s`** (~47% of `seal_total`)
  - `v8_seal_install_sidecar`: **`16.6–17.7 ms`**
- **Lock contention is not the cause**: `v8_seal_wait_state_lock`, `v8_seal_wait_segments_lock`, `v8_seal_wait_active_memtable_lock`, and `pitr_barrier_lock_wait` were all **`< 0.01 ms`**. No memtable flushes occurred during the measurement window (`flush_total` count = 0).
- **Archive runs after admission resumes**: `pitr_archive_total` took **`3.34–3.57 s`** per completed archive inside the window (running outside `pitr_admission_stopped`).
- **Optimization takeaway**: the dominant multi-second stall is the **redundant second full-segment WAL scan and seal rebuild inside `v8_seal_install_successor`** (`load_v8_sealed_recovery_source()` → `verify_wal_from_reader()` → `build_v8_seal_from_reader()`), immediately after `v8_seal_prepare` just performed the exact same scan and seal build while admission was already stopped. Eliminating that duplicate rebuild alone would cut stop-the-world rotation pause time nearly in half (`~3.9 s → ~2.1 s` for `1 KiB`, `~5.6 s → ~2.9 s` for `256 B`), before any further work to move seal construction off the stop-the-world path.

## Environment & Methodology

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`), 16 vCPUs (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), ~125.8 GiB RAM, kernel `7.0.0-1022-gcp`.
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4`, `rw,noatime`) mounted at `/mnt/test-ssd` (reconfigured from the default 2-disk RAID0 before cloning/running).
- **Toolchain**: repo-pinned `nightly-2026-12-01` (`1.102.0-nightly (75a3786af 2026-11-30)`). Note: `host-metadata.json` records `rustc 1.100.1` because `rustc --version` was invoked outside the repository directory.
- **Builds** (clean checkout of `a0c40349e6ad06fb879ad1a2247d0ec2d9313fa6`, zero patches):
  - `bench` (`--release --features bench`): SHA-256 `73463e95dbdbcc4a5d3c2fa73ba01b7683c2be8bc173cc2b5521e08c35c06ee3`
  - `release` (`--release --no-default-features`): SHA-256 `a1565fd7720d894801ee65792c4d72c1ca95ae30f03b308a6a5d5eba8451285e`
- **Common `write-perf` arguments**:
  `--bench wal_async_point --threads <W> --value-size <V> --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --tokio-threads 8 --pitr-max-segment-bytes 536870912 --target-sst-size 536870912 --timed-steady --warmup-secs 2 --measurement-secs 10 --latency-sample-every 10 --output json`
- **Zero-env production defaults**: all `TOYKV_*` variables stripped before launching `write-perf`. Active WAL parameters verified in raw JSON (`v8_header_flags: 1`, `v8_data_backend: "worker"`, `v8_max_inflight_tickets: 512`, `v8_native_prep_permits: 4`, `v8_native_direct_tokio_point: true`).
- **Process affinity / RSS / CPU sampling**: `preexec_fn` pinned each child to CPUs `0..16`; peak RSS measured per child via `os.wait4`; thread CPU% sampled via `/proc/<pid>/task` with `os.waitid(WNOWAIT)`. Because each run spent >50% of the window paused in rotation, the single `3.0–10.5s` thread snapshot caught mostly stalled intervals (`wal_io_worker_cpu_pct` `0.0%–5.9%`).
- **Measurement-window accounting caveat**: in `write-perf.rs` (`--timed-steady`), `drain_elapsed_ms` includes CPU/counter sampling performed between `measure_end` and the `JoinSet` drain loop, while the 30s drain timeout bounds only the subsequent join. WAL pipeline counters (`wal_pipeline_includes_drain: true`) include in-flight drain operations. Per-segment WAL SQE counter deltas (`worker_data_sqes_submitted`, `worker_fsync_sqe_count`) are omitted (blank) in `runs.csv` whenever `rotation_event_count > 0` because `benchmark_wal_io_diagnostics()` reads only the current active segment's counters and cannot be subtracted across segment rotations.

## Full Run Matrix (6 Diagnostic + 2 Formal)

| Run ID | Build | Clients | Value | TPS | Ops (meas) | Ops (incl. drain) | P50 (ms) | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | RSS (MiB) | Dev Write (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_512m_r1` | `bench` | 512 | 1024 B | 56,408.2 | 564,141 | 564,653 | 2.079 | 3.484 | 4.680 | 5,908.0 | 2.1 | 1,785.0 | 3,782.1 |
| `diag_c512_1k_512m_r2` | `bench` | 512 | 1024 B | 56,452.3 | 564,544 | 565,056 | 2.126 | 3.582 | 4.877 | 5,841.1 | 1.9 | 1,805.2 | 3,774.2 |
| `diag_c512_256b_512m_r1` | `bench` | 512 | 256 B | 112,574.9 | 1,125,846 | 1,126,358 | 1.923 | 3.164 | 3.934 | 5,660.6 | 1.8 | 1,638.1 | 2,653.6 |
| `diag_c512_256b_512m_r2` | `bench` | 512 | 256 B | 115,420.2 | 1,154,302 | 1,154,814 | 1.889 | 3.282 | 5.440 | 6,785.6 | 6,642.0 | 1,617.8 | 3,261.8 |
| `diag_c128_1k_512m_r1` | `bench` | 128 | 1024 B | 44,898.7 | 449,033 | 449,160 | 0.667 | 1.396 | 1.642 | 5,772.5 | 0.8 | 1,571.4 | 3,599.0 |
| `diag_c128_1k_512m_r2` | `bench` | 128 | 1024 B | 44,166.9 | 441,673 | 441,801 | 0.641 | 1.375 | 1.626 | 5,880.9 | 0.7 | 1,559.4 | 3,584.3 |
| `formal_c512_1k_512m_r1` | `release` | 512 | 1024 B | 35,988.4 | 359,901 | 360,413 | 1.932 | 3.471 | 5,985.9 | 5,990.2 | 616.7 | 1,692.4 | 3,177.2 |
| `formal_c512_256b_512m_r1` | `release` | 512 | 256 B | 126,648.2 | 1,266,587 | 1,267,099 | 1.816 | 3.436 | 4.265 | 5,428.8 | 2.5 | 2,340.6 | 2,665.0 |

### Formal vs. Diagnostic Comparison

- **`C512 / 256 B`**: `formal` achieved **`126,648.2 TPS`** vs. `diag` **`112,574.9 / 115,420.2 TPS`** (~10–12% difference; both experienced a single `512 MiB` rotation with `max_ms` of `5.4–6.8 s`). Because `formal` and `diag` runs experience different rotation alignments within the 10-second measurement window (and `formal` has no rotation-phase timestamps), this throughput difference cannot be attributed directly to `bench` instrumentation overhead.
- **`C512 / 1 KiB`**: `formal` reported **`35,988.4 TPS`** (`p999 = 5,985.9 ms`, `drain_ms = 616.7 ms`, `dev_bytes = 3,177.2 MiB`) vs. `diag` **`56,408.2 / 56,452.3 TPS`** (`p999 = 4.68 / 4.88 ms`, `drain_ms = 1.9–2.1 ms`). In the `diag` runs, `seg 2→3` straddled the warmup→measurement boundary (so only its `1.75 s` `install_successor` phase fell inside the window, leaving `5.66–5.69 s` total stopped). In the `formal` run, the lower `ops` count (`359,901` vs. `564,141`) and `5,985.9 ms` `p999` reflect more stop-the-world rotation stall time landing inside the 10-second measurement window (with `616.7 ms` still draining past `measure_end`).
- On `diag_c512_256b_512m_r2`, `drain_elapsed_ms` was `6,642.0 ms` (`max_ms = 6,785.6 ms`) because a rotation started right as the measurement window ended and blocked in-flight tasks during post-deadline drain.

## Window-Clipped Stall Phase Breakdown (Diagnostic Runs)

All values below are clipped strictly to `[measure_start, measure_end]` (`10,000 ms` nominal).

| Run ID | `pitr_admission_stopped` (ms / % of 10s) | `v8_seal_prepare` (ms) | `v8_seal_install_successor` (ms) | `v8_seal_install_sidecar` (ms) | `v8_seal_total` (ms) | `pitr_archive_total` (ms) | `flush_total` | `v8_seal_wait_state_lock` (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_512m_r1` | 5,663.01 (56.6%) | 2,144.33 (n=1) | 3,499.51 (n=2) | 6.90 (n=1) | 5,663.00 (n=2) | 4,313.48 (n=2) | 0 | 0.00 |
| `diag_c512_1k_512m_r2` | 5,690.84 (56.9%) | 2,183.89 (n=1) | 3,488.97 (n=2) | 6.85 (n=1) | 5,690.83 (n=2) | 4,299.99 (n=2) | 0 | 0.00 |
| `diag_c512_256b_512m_r1` | 5,655.71 (56.6%) | 2,968.17 (n=1) | 2,641.58 (n=1) | 17.73 (n=1) | 5,655.66 (n=1) | 2,993.07 (n=1) | 0 | 0.00 |
| `diag_c512_256b_512m_r2` | 5,466.29 (54.7%) | 2,834.81 (n=1) | 2,587.87 (n=1) | 16.62 (n=1) | 5,466.25 (n=1) | 3,339.29 (n=1) | 0 | 0.00 |
| `diag_c128_1k_512m_r1` | 5,734.14 (57.3%) | 2,155.83 (n=1) | 3,561.33 (n=2) | 6.13 (n=1) | 5,734.13 (n=2) | 4,217.56 (n=2) | 0 | 0.00 |
| `diag_c128_1k_512m_r2` | 5,733.20 (57.3%) | 2,153.98 (n=1) | 3,561.87 (n=2) | 6.25 (n=1) | 5,733.19 (n=2) | 4,216.35 (n=2) | 0 | 0.00 |

Note: in all `1 KiB` runs, `seg 2→3` began during warmup, so its `v8_seal_prepare` fell before `measure_start` and only `v8_seal_install_successor` was clipped into the window; full per-rotation phase durations are listed below.

## Per-Rotation Event Timelines

`*_clipped_ms` fields are clipped to `[measure_start, measure_end]`; `*_full_ms` fields are full unclipped durations of that rotation phase. Full data is in [`rotation_events.csv`](rotation_events.csv).

| Run ID | Seg Transition | Started Offset (ms) | `admission_stopped_clipped_ms` | `seal_wait_state_lock_full_ms` | `seal_prepare_full_ms` | `install_successor_full_ms` | `seal_total_full_ms` | `archive_clipped_ms` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag_c512_1k_512m_r1` | 2 → 3 | 0.0 | 1,747.1 | 0.0002 | 2,115.2 | 1,746.9 | 3,881.3 | 3,447.5 |
| `diag_c512_1k_512m_r1` | 3 → 4 | 5,219.2 | 3,915.9 | 0.0003 | 2,144.3 | 1,752.6 | 3,915.9 | 0.0 |
| `diag_c512_1k_512m_r2` | 2 → 3 | 0.0 | 1,762.1 | 0.0002 | 2,104.5 | 1,762.0 | 3,885.8 | 3,434.8 |
| `diag_c512_1k_512m_r2` | 3 → 4 | 5,206.5 | 3,928.7 | 0.0002 | 2,183.9 | 1,727.0 | 3,928.7 | 0.0 |
| `diag_c512_256b_512m_r1` | 2 → 3 | 1,352.1 | 5,655.7 | 0.0002 | 2,968.2 | 2,641.6 | 5,655.7 | 0.0 |
| `diag_c512_256b_512m_r2` | 2 → 3 | 1,195.3 | 5,466.3 | 0.0001 | 2,834.8 | 2,587.9 | 5,466.2 | 3,339.3 |
| `diag_c128_1k_512m_r1` | 2 → 3 | 0.0 | 1,788.5 | 0.0002 | 2,159.8 | 1,788.5 | 3,965.2 | 3,571.9 |
| `diag_c128_1k_512m_r1` | 3 → 4 | 5,368.8 | 3,945.7 | 0.0002 | 2,155.8 | 1,772.8 | 3,945.6 | 0.0 |
| `diag_c128_1k_512m_r2` | 2 → 3 | 0.0 | 1,782.3 | 0.0002 | 2,172.7 | 1,782.3 | 3,971.9 | 3,572.1 |
| `diag_c128_1k_512m_r2` | 3 → 4 | 5,404.9 | 3,950.9 | 0.0001 | 2,154.0 | 1,779.6 | 3,950.9 | 0.0 |

## Artifact Verification & GCP Cleanup

- **Local archive**: `rfs-z3-attrib-results.tar.gz` (49 KiB), SHA-256:
  `e4b1a5e161c6cc41f9a82fcee18d759923e2671d5e5633828bb7b1ffef11e260`
- **Completeness check**: `sha256sum -c` passed; `summary.json` reports `complete: true` (`8/8`); `remote-exit.json` reports `failed: false` (`runs_started: 8`); all 8 runs have valid paired `result.json` + `run-metadata.json` with `rc: 0`.
- **GCP teardown**: `terraform destroy` destroyed all 5 resources (VM, lifetime anchor, `/32` SSH firewall rule, subnet, isolated VPC) after local archive verification passed. All 6 `gcloud` list checks (`instances`, `disks`, `firewall-rules`, `networks`, `subnets`, `routes`) returned `[]`.
- **Retained files in this directory**:
  - `README.md` (this report)
  - `runs.csv` (recomputed from raw `result.json` + `run-metadata.json` using exact `LatencyRecord` field names)
  - `rotation_events.csv` (10 per-rotation timeline events)
  - `summary.json`, `plan.json`, `builds.json`, sanitized `host-metadata.json`, `remote-exit.json`
  - `run_rfs_z3.py` (final runner script with fixed `LatencyRecord` CSV extraction)
