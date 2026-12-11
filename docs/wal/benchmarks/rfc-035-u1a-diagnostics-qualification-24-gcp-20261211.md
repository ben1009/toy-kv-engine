# RFC 035 U1a Diagnostics Qualification (24-Run Baseline, 2026-12-11)

This report records the verified 24-run GCP baseline diagnostics qualification for [RFC 035](../../../rfcs/035-native-async-durability-pipeline-and-default.md) U1a on `main` (`259d918f`), together with the exact diagnostic gaps that motivate the unified sampled `T0–T8` durability-cycle trace.

## Environment and Artifact Verification

- **Machine**: GCP `c4-standard-16-lssd` (`us-central1-c`, 16 vCPU `Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz`, 1 socket / 8 cores / 2 threads per core)
- **OS / Kernel**: Ubuntu 24.04, Linux `7.0.0-1021-gcp` (`x86_64`)
- **Storage**: 2 × 375 GiB Local NVMe RAID0 (`/dev/md0`, 512 KiB chunks) formatted `ext4` (`rw,relatime,discard,stripe=256`)
- **Source Commit**: `259d918f` (`main`)
- **Host Qualification Sanity**:
  - `qual-w16`: `57,715.9 ops/s`, P99 `0.747 ms`
  - `qual-w32`: `72,447.4 ops/s`, P99 `1.058 ms`
- **Matrix Status**: `24/24` runs completed (`exit_code = 0`), verified local archive SHA-256 `6964a2b44e2c4b56e470a0f0709f579ebb173fe0e1b1f19bc94d53aad12d3ac1`

## Probe Overhead (`ON` vs `OFF`, 3-Rep Paired Medians)

`ON` enables `--wal-sync-diagnostics` for both drivers plus `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1` on `v8_short`.

| Workload | Driver | OFF TP (ops/s) | ON TP (ops/s) | TP Delta | OFF CPU/put (µs) | ON CPU/put (µs) | CPU/put Delta | OFF P99 (ms) | ON P99 (ms) | P99 Delta | ≤ 5% CPU Gate |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `Point8` | `v8_segment` | 37,339.7 | 36,550.3 | -2.02% | 44.54 | 47.25 | **+5.78%** | 0.641 | 0.634 | -0.74% | Fail (> 5%) |
| `Point8` | `v8_short` | 36,863.7 | 36,045.7 | -2.02% | 37.45 | 38.50 | +2.93% | 0.759 | 0.769 | +1.30% | Pass |
| `AsyncC16` | `v8_segment` | 61,967.2 | 59,850.2 | -4.65% | 56.57 | 60.28 | **+5.64%** | 0.708 | 0.712 | +0.60% | Fail (> 5%) |
| `AsyncC16` | `v8_short` | 57,344.9 | 56,217.3 | -1.98% | 54.67 | 55.65 | +1.39% | 0.844 | 0.837 | -0.83% | Pass |

`v8_segment` exceeds the 5% CPU/put probe overhead gate on both `Point8` (+5.78%) and `AsyncC16` (+5.64%) because it records an un-sampled `WalSyncObservation` for every single durability cycle (12,914–12,961 samples on `Point8`; 11,912–12,118 samples on `AsyncC16`).

## `AsyncC16` Native Path Verification

Across all 12 `AsyncC16` runs (`v8_segment` and `v8_short`, `OFF` and `ON`, 3 reps each):

- `async_point_native_count`: `100,000` (12/12 runs)
- `async_point_blocking_point_count`: `0` (12/12 runs)

This confirms `AsyncC16` exercises the native async `put_async` path end-to-end without falling back to the blocking executor.

## Existing Diagnostic Gaps Uncovered

1. **`--wal-completion-timeline` incompatible with progress ring**: Fails immediately on default V8 Parallel with `Error: V8 completion timeline diagnostics are not supported with the progress ring`.
2. **Un-sampled `v8_segment` `sync_observations` overhead**: Recording `WalSyncObservation` on every cycle pushes CPU/put overhead to +5.64%–+5.78% (> 5% gate).
3. **Asymmetric schemas between drivers**: `v8_segment` populates `wal_pipeline.sync_observations` with `worker_critical_path = None`, whereas `v8_short` populates `wal_pipeline.worker_critical_path` (66 aggregate/histogram keys) with `sync_observations = []`.
4. **Missing unified `T0–T8`, `T1 → T2` wait attribution, and slowest-1% request correlation**: Neither driver emits a unified sampled per-cycle `T0–T8` timeline (`T0` DATA CQE observed through `T8` client resumed), nor decomposes `T1 → T2` (`previous Fsync` vs `coalesce window` vs `coordinator retry` vs `extent pending` vs `worker scheduling`), nor correlates slowest-1% client requests with `(segment_incarnation, ticket, cycle_id, prev_cycle_id)`.

## Initial `worker_critical_path` Signals (`v8_short` Rep 1)

| Metric | `Point8` (`v8_short` ON r1) | `AsyncC16` (`v8_short` ON r1) |
| --- | --- | --- |
| `coalesce_wait` | 8,104 episodes (`total=227.0 ms`, `p50=24.6 µs`, `p99=98.3 µs`) | 7,665 episodes (`total=222.6 ms`, `p50=24.6 µs`, `p99=98.3 µs`) |
| `extent_pending_wait` | 389 episodes (`total=99.6 ms`, `p50=282.0 µs`) | 447 episodes (`total=111.3 ms`, `p50=262.1 µs`) |
| `frontier_enqueue_to_submit` | 23,822 (`p50=0.26 µs`, `p99=1.79 µs`) | 13,681 (`p50=0.38 µs`, `p99=6.14 µs`) |
| `fsync_enqueue_to_submit` | 23,822 (`p50=0.45 µs`, `p99=5.12 µs`) | 13,681 (`p50=0.77 µs`, `p99=12.29 µs`) |
| `publish_to_durable` | 23,822 (`p50=8.19 µs`, `p99=28.67 µs`) | 13,681 (`p50=10.24 µs`, `p99=28.67 µs`) |
| `cq_arrived_during_publish_count` | 19,796 | 14,574 |
| `data_cqe_during_fsync_count` | 13,775 | 24,075 |
