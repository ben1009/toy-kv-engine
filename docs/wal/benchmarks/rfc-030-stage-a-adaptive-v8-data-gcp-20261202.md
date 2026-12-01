# RFC 030 Stage A (Adaptive V8 DATA Backend) — GCP A5 Performance Qualification

- **Date**: 2026-12-02
- **PR**: #597 (`perf/v8-adaptive-data-a1`)
- **Host Shape**: `c4-standard-16-lssd` (16 vCPUs, 2x NVMe Local SSD RAID0 `/dev/md/test-ssd` at `/mnt/test-ssd`), `us-central1-c`
- **Arms**:
  - **A**: `main` (`b852ca6906f84898892fd667d83424e25d744121`) — RFC 029 default Worker
  - **B**: `#597` (`f14d9ab30c06b48cdd5d354264c6819eedd3b653`) — `TOYKV_WAL_V8_DATA_BACKEND=worker`
  - **C**: `#597` (`f14d9ab30c06b48cdd5d354264c6819eedd3b653`) — `TOYKV_WAL_V8_DATA_BACKEND=solo_direct TOYKV_WAL_V8_SOLO_SERIAL_POINT=1`
  - **D**: `#597` (`f14d9ab30c06b48cdd5d354264c6819eedd3b653`) — `TOYKV_WAL_V8_DATA_BACKEND=adaptive`
- **Scored Methodology**: 5 counterbalanced blocks per workload, full latency sampling (`--latency-sample-every 1`), 1 KiB values, `--wal --pitr --pitr-format v8 --wal-io-mode parallel --target-sst-size 1048576 --compaction none`. Total 80 scored runs (`summary.json`: `complete: true`, `runs_planned: 80`, `runs_completed: 80`; `remote-exit.json`: `failed: false`, `runs_started: 80`).
- **Local Artifact Archive**: `bench-results/a5-adaptive-20261202/a5-adaptive-results.tar.gz` (SHA-256 `be7b5610dd9c4bc4...`, verified locally before VM teardown).

## 1. Point1 Comparison (A vs B vs C vs D, 100k ops, 5 blocks)

| Arm | Throughput (ops/s) | CPU / Put (us) | P50 (us) | P99 (us) | Context Switches |
|---|---:|---:|---:|---:|---:|
| A (`main` Worker) | 8,806.6 | 52.18 | 105.1 | 364.4 | 412,441 |
| B (`#597` Worker) | 8,758.6 | 52.12 | 104.9 | 376.0 | 412,378 |
| C (`#597` SoloDirect) | 12,510.2 | 22.56 | 73.9 | 263.8 | 212,358 |
| **D (`#597` Adaptive)** | **12,522.2** | **22.40** | **73.7** | **269.0** | **212,328** |

- **D vs A**: **+42.19%** throughput, **-57.07%** CPU/put, **-26.19%** P99 latency, **-48.52%** context switches.
- **D vs C**: **+0.10%** throughput, **-0.71%** CPU/put, **+1.96%** P99 latency (within the 2% regression budget).

## 2. Concurrent Point & Batch Guardrails (B vs D, 5 counterbalanced pairs per workload)

| Workload | Params | Arm B (Worker) | Arm D (Adaptive) | D vs B Throughput | D vs B CPU/op | D vs B P99 |
|---|---|---:|---:|---:|---:|---:|
| **Point2** | 2T, 100k ops | 12,997.3 ops/s / 45.56 us / P99 483.6 us | 12,905.6 ops/s / 45.36 us / P99 460.4 us | -0.71% | -0.44% | -4.81% |
| **Point4** | 4T, 100k ops | 22,692.0 ops/s / 39.14 us / P99 522.9 us | 22,749.1 ops/s / 39.40 us / P99 513.0 us | +0.25% | +0.66% | -1.90% |
| **Point8** | 8T, 100k ops | 36,761.1 ops/s / 43.42 us / P99 715.1 us | 37,144.3 ops/s / 43.52 us / P99 714.9 us | +1.04% | +0.23% | -0.03% |
| **Point16** | 16T, 100k ops | 54,117.4 ops/s / 53.32 us / P99 789.1 us | 52,929.0 ops/s / 53.32 us / P99 907.7 us | -2.20%* | +0.00% | +15.03%* |
| **Batch16** | 8T, B16, 250k ops | 284,485.1 ops/s / 6.90 us / P99 663.2 us | 283,626.5 ops/s / 6.92 us / P99 664.5 us | -0.30% | +0.35% | +0.20% |
| **Batch64** | 8T, B64, 500k ops | 608,237.4 ops/s / 4.52 us / P99 1401.0 us | 608,073.1 ops/s / 4.56 us / P99 1388.1 us | -0.03% | +0.80% | -0.92% |

*\*Point16 per-pair breakdown*: `b1`, `b3`, `b4`, and `b5` were flat (`D` median `53,699.7 ops/s` vs `B` `54,218.5 ops/s` = `-0.96%`; `D` median P99 `785.0 us` vs `B` `792.1 us` = `-0.90%`; CPU/op `+0.00%`). A single `b2-D` tail outlier (`49,305.9 ops/s`, P99 `1,410.4 us`, normal P50 `253.2 us`) skewed the 5-pair mean.

## 3. Separate Diagnostic Runs & I/O Metadata

All 6 diagnostic runs (`--wal-sync-diagnostics --wal-cpu-attribution-sample-every 64`) reported `data.o_direct=true`, `frontier.o_direct=true`, and `wal_io_stable=true`:

- `point1-A`: `8,671.8 ops/s`, `sync_count=100,000`
- `point1-B`: `8,807.3 ops/s`, `sync_count=100,000`
- `point1-C`: `12,467.3 ops/s`, `sync_count=100,000`
- `point1-D`: `12,340.2 ops/s`, `sync_count=100,000`
- `point8-B`: `36,308.1 ops/s`, `sync_count=12,765`
- `point8-D`: `35,090.5 ops/s`, `sync_count=12,794`

Release-mode `v8_adaptive` tests (`cargo test --locked --release --package kv-engine --lib v8_adaptive`) also passed on the `c4-standard-16-lssd` host.

## 4. Cloud Cleanup

After transferring and verifying `a5-adaptive-results.tar.gz`, `terraform destroy` destroyed all 5 temporary GCP resources (VM, boot disk, SSH firewall rule, subnet, isolated VPC), and `gcloud compute` inventory checks confirmed 0 remaining resources.
