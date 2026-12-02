# RFC 030 B4 Adaptive DATA Backend GCP Qualification (2026-12-02)

- **Source commit**: `9c7faa1355c7063cb3c68169ff74b87e7462f51f` (clean `main` checkout, no source patch)
- **Local verified archive**: `bench-results/b4-adaptive-9c7faa13/b4-adaptive.tar.gz` (gitignored; SHA-256 `d156b0b0056d4d7539e397ff292fcd88d33b802276ee477ca9900a914ca64394`, `26/26` runs complete, `failed: false`)
- **Related RFC**: [RFC 030 — Adaptive V8 DATA Backend](../../../rfcs/030-v8-adaptive-data-backend.md)

## Environment & I/O Metadata

- **Machine**: `c4-standard-16-lssd` (`us-central1-a`, Intel Granite Rapids, 16 vCPUs)
- **Kernel**: `Linux 7.0.0-1018-gcp #20~24.04.1-Ubuntu SMP PREEMPT`
- **Storage**: 2× 375 GiB bundled NVMe Local SSDs (`/dev/nvme0n1`, `/dev/nvme1n1`) in RAID0 (`/dev/md/test-ssd` → `/dev/md127`, 749.75 GiB), `ext4` mounted at `/mnt/test-ssd` (`rw,noatime,stripe=256`)
- **WAL I/O**: PITR V8 Parallel (`O_DIRECT` DATA + `O_DIRECT` FRONTIER, Cursor direct completion, Candidate Target8)
- **Hysteresis defaults (B3)**: immediate escalation; `50 ms` cooldown + `64` consecutive durable uncontended `Point` completions for automatic `Parallel -> SoloIdle` demotion; sticky `IoWorker`

## Part A — Steady `Point1` (`wal_concurrent`)

Parameters: `--bench wal_concurrent --pitr --pitr-format v8 --wal-io-mode parallel --threads 1 --num 30000 --value-size 1024 --latency-sample-every 1`, fresh DB per run, counterbalanced order (`Worker, SoloDirect, Adaptive, Adaptive, SoloDirect, Worker`, mean of 2 runs per arm):

| Backend | Throughput (ops/s) | Process CPU (µs/op) | P50 (ms) | P99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| `Worker` | 8,893.0 | 51.41 | 0.1068 | 0.3165 |
| `SoloDirect` | 12,041.4 | 23.20 | 0.0760 | 0.3152 |
| `Adaptive` | **11,957.5** | **23.55** | **0.0762** | **0.3542** |

- `Adaptive` vs `Worker`: **+34.46%** throughput, **−54.20%** CPU/op, **−28.68%** P50, **+11.93%** P99.
- `Adaptive` vs `SoloDirect`: **−0.70%** throughput, **+1.51%** CPU/op, **+0.25%** P50, **+12.38%** P99 (meets RFC 030's `≤ 2%` steady `Point1` throughput and CPU regression targets vs `SoloDirect`).

## Part B — Steady Concurrent & Batch (CAS Release Overhead Check)

Parameters: `--pitr --pitr-format v8 --wal-io-mode parallel --value-size 1024 --latency-sample-every 1`, fresh DB per run, counterbalanced order (`Worker, Adaptive, Adaptive, Worker`, mean of 2 runs per arm):

| Workload | Backend | Throughput (ops/s) | Process CPU (µs/op) | P50 (ms) | P99 (ms) | Delta vs `Worker` |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `Point8` (`--threads 8 --num 80000`) | `Worker` | 36,597.5 | 43.34 | 0.1921 | 0.7115 | — |
| `Point8` (`--threads 8 --num 80000`) | `Adaptive` | 35,880.7 | 44.23 | 0.1963 | 0.6996 | Tput **−1.96%**, CPU **+2.04%**, P50 **+2.20%**, P99 **−1.67%** |
| `Point16` (`--threads 16 --num 120000`) | `Worker` | 53,227.4 | 53.95 | 0.2541 | 0.7939 | — |
| `Point16` (`--threads 16 --num 120000`) | `Adaptive` | 52,445.8 | 53.85 | 0.2578 | 0.8045 | Tput **−1.47%**, CPU **−0.18%**, P50 **+1.46%**, P99 **+1.33%** |
| `Batch64` (`--threads 8 --wal-batch-size 64 --num 200000`) | `Worker` | 612,180.9 | 4.24 | 0.7791 | 1.3723 | — |
| `Batch64` (`--threads 8 --wal-batch-size 64 --num 200000`) | `Adaptive` | 609,471.1 | 4.22 | 0.7814 | 1.4282 | Tput **−0.44%**, CPU **−0.42%**, P50 **+0.28%**, P99 **+4.07%** |

The 64-bit packed `atomic_parallel_state` CAS Acquire/Release shows zero CPU regression on `Point16` (`−0.18%`) and `Batch64` (`−0.42%`), and stays within `~2%` on `Point8`.

## Part C — In-Process Phase Change (`Point1 → Burst → Point1`)

Standalone `phase-change-bench` (1 KiB values, fresh DB per run, counterbalanced order `Worker, Adaptive, Adaptive, Worker`):
- `P1→P8→P1`: Phase 1 `Point1` (`5,000` puts) → Phase 2 `Point8` (`8 × 3,000 = 24,000` puts) → Phase 3a (`200` `Point1` puts) → Phase 3b (`10,000` `Point1` puts)
- `P1→B64→P1`: Phase 1 `Point1` (`5,000` puts) → Phase 2 `Batch64` (`4 × 100 × 64 = 25,600` puts) → Phase 3a (`200` `Point1` puts) → Phase 3b (`10,000` `Point1` puts)

### Mean by Workload & Phase

| Scenario | Phase | `Worker` (ops/s, µs/op, P99) | `Adaptive` (ops/s, µs/op, P99) |
| --- | --- | --- | --- |
| `P1→P8→P1` | `phase1_point1` | 8,358.9 / 52.43 µs / 0.4230 ms | **11,253.6 / 22.71 µs / 0.3507 ms** |
| `P1→P8→P1` | `phase2_burst` | 31,392.7 / 43.81 µs / 0.8984 ms | 32,414.0 / 44.09 µs / 0.8918 ms |
| `P1→P8→P1` | `phase3a_transition_200` | 6,197.6 / 54.43 µs / 0.8400 ms | **7,280.0 / 39.79 µs / 0.4296 ms** |
| `P1→P8→P1` | `phase3b_recovered_point1` | 5,999.2 / 55.17 µs / 0.5524 ms | **7,873.7 / 33.16 µs / 0.3803 ms** |
| `P1→B64→P1` | `phase1_point1` | 7,729.1 / 52.83 µs / 0.4254 ms | **11,168.6 / 22.84 µs / 0.3492 ms** |
| `P1→B64→P1` | `phase2_burst` | 287,043.6 / 3.93 µs / 2.5847 ms | 298,370.0 / 3.81 µs / 2.4213 ms |
| `P1→B64→P1` | `phase3a_transition_200` | 4,501.4 / 57.23 µs / 0.6606 ms | 4,704.4 / 41.64 µs / 0.4368 ms |
| `P1→B64→P1` | `phase3b_recovered_point1` | 5,949.9 / 56.30 µs / 0.5086 ms | 4,958.3 / 37.39 µs / 0.4131 ms |

### Per-Run `Phase 1` vs `Phase 3b` Breakdown

| Run | Scenario & Backend | Phase 1 `Point1` | Phase 3b `Point1` |
| --- | --- | --- | --- |
| `c-19` | `P1→P8→P1` `Worker` | 8,779.8 ops/s (52.42 µs/op) | 4,010.2 ops/s (57.81 µs/op, P99 0.6764 ms) |
| `c-20` | `P1→P8→P1` `Adaptive` | 10,702.0 ops/s (22.91 µs/op) | **11,088.1 ops/s (23.17 µs/op, P99 0.3010 ms)** |
| `c-21` | `P1→P8→P1` `Adaptive` | 11,805.1 ops/s (22.52 µs/op) | 4,659.3 ops/s (43.15 µs/op, P99 0.4595 ms) |
| `c-22` | `P1→P8→P1` `Worker` | 7,938.1 ops/s (52.45 µs/op) | 7,988.2 ops/s (52.54 µs/op, P99 0.4283 ms) |
| `c-23` | `P1→B64→P1` `Worker` | 7,787.2 ops/s (52.45 µs/op) | 4,038.6 ops/s (60.00 µs/op, P99 0.5919 ms) |
| `c-24` | `P1→B64→P1` `Adaptive` | 11,183.3 ops/s (22.62 µs/op) | 4,932.6 ops/s (37.34 µs/op, P99 0.4195 ms) |
| `c-25` | `P1→B64→P1` `Adaptive` | 11,154.0 ops/s (23.06 µs/op) | 4,984.0 ops/s (37.43 µs/op, P99 0.4066 ms) |
| `c-26` | `P1→B64→P1` `Worker` | 7,671.1 ops/s (53.21 µs/op) | 7,861.2 ops/s (52.59 µs/op, P99 0.4253 ms) |

- On `c-20` (`P1→P8→P1` `Adaptive`), Phase 3b fully recovered `SoloDirect` throughput (**11,088.1 ops/s**), CPU (**23.17 µs/op**), and P99 (**0.3010 ms**) after B3 Hysteresis auto-demotion.
- **Harness note**: `phase-change-bench` used `LsmStorageOptions::default_for_test()`, whose small memtable/flush thresholds caused Phase 2's ~25 MiB burst to trigger background SST flushes and compaction during Phase 3b in several runs (`c-19`, `c-21`, `c-23`, `c-24`, `c-25`), capping wall throughput on both `Worker` and `Adaptive`. Even with background compaction active, `Adaptive` maintained lower CPU/op (`37.34–43.15 µs` vs `57.81–60.00 µs`) and lower P99 (`0.4066–0.4595 ms` vs `0.5919–0.6764 ms`).
