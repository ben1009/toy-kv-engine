# RFC 030 B4 Round-2 Adaptive DATA Backend GCP Qualification (2026-12-02)

- **Source commit**: `8048e6040c5cba8fb689cd50d4235b468f9f35ee` (clean `main` checkout, no WAL core changes)
- **Local verified archive**: `bench-results/b4-adaptive-r2/b4-r2.tar.gz` (gitignored; SHA-256 `46e59a8b871e42dc3cddb04717b6c995ff44717f3988247b17c756ba2dad2a3d`, `60/60` scored runs + `4/4` isolated diagnostic runs complete, `failed: false`)
- **Related RFC**: [RFC 030 — Adaptive V8 DATA Backend](../../../rfcs/030-v8-adaptive-data-backend.md)
- **Previous B4 run**: [RFC 030 B4 Adaptive DATA Backend GCP Qualification (Round 1)](rfc-030-v8-adaptive-b4-gcp-20261202.md)

## Environment & I/O Metadata

- **Machine**: `c4-standard-16-lssd` (`us-central1-c`, Intel Granite Rapids, 16 vCPUs)
- **Kernel**: `Linux 7.0.0-1018-gcp #20~24.04.1-Ubuntu SMP PREEMPT` (`x86_64`)
- **Storage**: 2× 375 GiB bundled NVMe Local SSDs (`/dev/nvme0n1`, `/dev/nvme1n1`) in RAID0 (`/dev/md/test-ssd` → `/dev/md127`), `ext4` mounted at `/mnt/test-ssd` (`rw,noatime,stripe=256`)
- **WAL I/O**: PITR V8 Parallel (`O_DIRECT` DATA + `O_DIRECT` FRONTIER, Cursor direct completion, Candidate Target8)
- **Harness isolation**: `NoCompaction`, `target_sst_size = 1 GiB`, `max_segment_bytes = 256 MiB`, `max_source_spool_bytes = 2 GiB`, fresh DB per run, `--latency-sample-every 1`, `5` counterbalanced pairs per workload scored by paired medians
- **Hysteresis defaults (B3)**: immediate escalation; `50 ms` cooldown + `64` consecutive durable uncontended `Point` completions for automatic `Parallel -> SoloIdle` demotion; sticky `IoWorker`

## Part A & B — Steady-State Paired Medians (`wal_concurrent`)

Each workload ran `5` counterbalanced pairs (`A, B, B, A, ...`, 10 runs per workload), scored by paired medians across the `5` pairs:

| Workload | Threads / Ops | Baseline | Baseline (Tput / CPU / P50 / P99) | `Adaptive` (Tput / CPU / P50 / P99) | Paired Median Delta (Tput / CPU / P50 / P99) |
| --- | --- | --- | --- | --- | --- |
| `point1` | `1` / `30,000` | `SoloDirect` | 12,560.9 ops/s · 22.24 µs · 0.0739 ms · 0.2569 ms | **12,403.2 ops/s · 22.55 µs · 0.0744 ms · 0.2640 ms** | **−0.64%** / **+1.40%** / **+0.70%** / **+1.39%** |
| `point2` | `2` / `40,000` | `Worker` | 12,734.7 ops/s · 44.61 µs · 0.1246 ms · 0.4488 ms | 12,570.0 ops/s · 44.64 µs · 0.1251 ms · 0.4651 ms | **−2.16%** / **+0.02%** / **+0.24%** / **−3.06%** |
| `point4` | `4` / `60,000` | `Worker` | 21,926.5 ops/s · 38.74 µs · 0.1503 ms · 0.5065 ms | 22,081.8 ops/s · 39.25 µs · 0.1490 ms · 0.4954 ms | **−0.04%** / **+1.34%** / **+0.36%** / **−4.45%** |
| `point8` | `8` / `80,000` | `Worker` | 36,852.6 ops/s · 42.78 µs · 0.1912 ms · 0.7010 ms | 36,562.1 ops/s · 43.19 µs · 0.1920 ms · 0.6976 ms | **−0.42%** / **+0.96%** / **+0.26%** / **−1.16%** |

- **`point1`**: passes all RFC 030 gates on paired medians — throughput `12,403.2 >= 12,000` ops/s, CPU `22.55 <= 25` µs/op, and vs `SoloDirect`: throughput `−0.64%` (`>= −2%`), CPU `+1.40%` (`<= +2%`), P99 `+1.39%` (`<= +5%`).
- **`point4` & `point8`**: pass all thresholds vs `Worker`.
- **`point2`**: passes CPU (`+0.02%`) and P99 (`−3.06%`) vs `Worker`, while paired-median throughput (`−2.16%`) is slightly below the `−2%` gate.

## Part C — In-Process Phase Change (`phase-change-bench`)

Each phase-change scenario ran `5` counterbalanced pairs (`10` runs per scenario) with `NoCompaction`, `target_sst_size = 1 GiB`, `max_segment_bytes = 256 MiB`, and `max_source_spool_bytes = 2 GiB`. Across all `20` phase-change runs, `max sst_files_after = 0` and `max wal_file_delta = 0`, confirming zero flush, compaction, or WAL segment rotation interference.

### `point1_point8_point1` (Paired Medians)

| Phase | `Worker` (Tput / CPU / P99) | `Adaptive` (Tput / CPU / P99) | Paired Median Delta (Tput / CPU) |
| --- | --- | --- | --- |
| `phase1_point1` | 9,010.0 ops/s · 50.97 µs · 0.2657 ms | **12,675.5 ops/s · 21.55 µs · 0.2544 ms** | **+39.72%** / **−57.73%** |
| `phase2_burst` | 34,988.9 ops/s · 42.60 µs · 0.8023 ms | 36,225.0 ops/s · 43.16 µs · 0.7568 ms | **+3.37%** / **+1.36%** |
| `phase3a_transition_200` | 4,955.2 ops/s · 53.91 µs · 0.2667 ms | **11,108.3 ops/s · 31.13 µs · 0.3270 ms** | **+22.83%** / **−38.96%** |
| `phase3b_recovered_point1` | 4,391.0 ops/s · 55.34 µs · 0.3385 ms | **12,585.4 ops/s · 21.98 µs · 0.2382 ms** | **+41.02%** / **−57.38%** |

- **Phase 3b / Phase 1 throughput ratio median**: `Worker` `0.493`, `Adaptive` **`0.996`** (per-pair `Adaptive`: `[0.412, 0.996, 0.997, 0.416, 1.0]`).
- **Phase 3b / Phase 1 CPU ratio median**: `Adaptive` **`1.021`** (per-pair `Adaptive`: `[1.978, 1.021, 1.013, 1.953, 1.008]`).

### `point1_batch64_point1` (Paired Medians)

| Phase | `Worker` (Tput / CPU / P99) | `Adaptive` (Tput / CPU / P99) | Paired Median Delta (Tput / CPU) |
| --- | --- | --- | --- |
| `phase1_point1` | 8,905.2 ops/s · 50.82 µs · 0.3272 ms | **12,473.3 ops/s · 21.42 µs · 0.2581 ms** | **+39.39%** / **−57.91%** |
| `phase2_burst` | 329,405.8 ops/s · 3.75 µs · 1.9051 ms | 354,617.9 ops/s · 3.77 µs · 1.8399 ms | **+7.59%** / **+0.55%** |
| `phase3a_transition_200` | 4,756.8 ops/s · 55.38 µs · 0.4409 ms | **5,232.7 ops/s · 40.92 µs · 0.4578 ms** | **+17.48%** / **−25.67%** |
| `phase3b_recovered_point1` | 4,800.5 ops/s · 53.91 µs · 0.3793 ms | **10,381.8 ops/s · 21.74 µs · 0.2833 ms** | **+19.85%** / **−58.56%** |

- **Phase 3b / Phase 1 throughput ratio median**: `Worker` `0.525`, `Adaptive` **`0.829`** (per-pair `Adaptive`: `[0.829, 0.43, 1.041, 0.992, 0.461]`).
- **Phase 3b / Phase 1 CPU ratio median**: `Adaptive` **`1.029`** (per-pair `Adaptive`: `[0.993, 1.685, 1.029, 1.01, 1.566]`).

The archived paired results show that Adaptive Point8 pair 1 recovered 41.2% of phase-1 throughput while its paired Worker run recovered 99.0%. In Batch64 pair 2 the corresponding figures were 43.0% and 94.2%. Both arms slowed in Point8 pair 4 and Batch64 pair 5. Adaptive Batch64 pair 1 recovered 82.9%, the median across all five Batch64 pairs. These runs exclude SST flush and WAL rotation by file counts. The archive contains phase aggregates; it cannot establish whether the anomalous windows used SoloDirect or Parallel, or attribute the slowdowns to the GCP host.

## Isolated Diagnostic Counter Runs (`TOYKV_WAL_V8_ADAPTIVE_DIAG=1`)

Four separate diagnostic runs (excluded from scored throughput/latency numbers) recorded adaptive state-transition counters:

| Run | `solo_direct_puts` | `parallel_puts` | `escalations` | `demotions` | `rebases` | `rebase_total_ns` | `cas_retries` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `diag-01-point1-adaptive` | 30,000 | 0 | 0 | 0 | 0 | 0 | 0 |
| `diag-02-point8-adaptive` | 1 | 79,999 | 1 | 0 | 0 | 0 | 4,013 |
| `diag-03-p1-p8-p1-adaptive` | 15,146 | 24,054 | 1 | 1 | 0 | 0 | 1,231 |
| `diag-04-p1-b64-p1-adaptive` | 15,136 | 464 | 1 | 1 | 0 | 0 | 0 |

These counters verify that steady `point1` executes `30,000 / 30,000` puts on `SoloDirect` with `0` escalations, and both phase-change workloads escalate once on burst and auto-demote once after B3 hysteresis (~54–64 puts into Phase 3a, putting `15,146` and `15,136` of `15,200` total single-writer puts across Phase 1 + Phase 3a + Phase 3b on `SoloDirect`).


The isolated diagnostic archive has counter output but no corresponding source
patch. The Round-3 [harness](../../../kv-engine/src/bin/phase-change-bench.rs)
and [runner](../../../scripts/rfc030-phase-change.py) are new implementations.
See the [Round-3 diagnostic procedure](rfc-030-v8-adaptive-b4-r3-diagnostic.md).
