# RFC 030 B4 Final Same-Host Qualification (Invalidated `v8-adaptive` Arm — Missing `bench` Feature)

> **Qualification Status: INVALID (`v8-adaptive` arm compiled without `feature = "bench"`)**
>
> In this 150-run execution, `remote.sh` built with `cargo build --locked --release --no-default-features --bin phase-change-bench --bin write-perf` (removing `required-features = ["bench"]` in `qualification.patch`). In [`kv-engine/src/wal/v8/leader.rs`](../../../kv-engine/src/wal/v8/leader.rs), `data_backend_kind_from_environment()` gates `TOYKV_WAL_V8_DATA_BACKEND` on `#[cfg(feature = "bench")]` and returns `WalV8DataBackendKind::Worker` under `#[cfg(not(feature = "bench"))]`. Consequently, every `v8-adaptive` run silently executed `WalV8DataBackendKind::Worker` instead of `Adaptive` (evidenced by `point1` `v8-adaptive` matching `v8-worker` at `8,914.1` vs `8,907.3` ops/s and `49.34` vs `49.25` µs CPU/put).
>
> The `v7` vs `v8-worker` measurements remain valid, but **`v8-adaptive` must be re-run with `--features bench` enabled** (and `TOYKV_WAL_V8_ADAPTIVE_DIAG` unset).

- **Base commit**: `396088d95b854da7b1f9e55ebaa6ee7de4475d6f` + `qualification.patch`
- **Local verified archive**: `bench-results/b4-qualification/b4-qualification.tar.gz` (gitignored; SHA-256 `c2d00ea5815c33962dfade580cb7b8ec9dd305d1d262f7e7afc34eca76251f5c`, `150/150` runs complete, `failed: false`)
- **Related RFC**: [RFC 030 — Adaptive V8 DATA Backend](../../../rfcs/030-v8-adaptive-data-backend.md)

## Environment & I/O Metadata

- **Machine**: `c4-standard-16-lssd` (`us-central1-c`, Intel(R) Xeon(R) 6985P-C CPU @ 2.30GHz, 16 vCPUs)
- **Kernel**: `Linux 7.0.0-1018-gcp #20~24.04.1-Ubuntu SMP PREEMPT` (`x86_64`)
- **Storage**: 2× 375 GiB NVMe Local SSDs (`/dev/nvme0n1`, `/dev/nvme1n1`) in RAID0 (`/dev/md/test-ssd` → `/dev/md127`, 749.7 GiB), `ext4` mounted at `/mnt/test-ssd` (`rw,noatime,stripe=256`)
- **Build flags used (root cause of invalid `v8-adaptive` arm)**: `cargo build --locked --release --no-default-features --bin phase-change-bench --bin write-perf`

## Measured Paired Medians (`150` runs: `5` triplets per workload, `10` triplets for `batch64-w8`)

Note: As explained above, the `v8-adaptive` column below actually executed `WalV8DataBackendKind::Worker` because `feature = "bench"` was disabled at compile time.

| Workload | `v7` (Tput / CPU / P99 or Recov%) | `v8-worker` (Tput / CPU / P99 or Recov%) | `v8-adaptive` [actually `Worker`] (Tput / CPU / P99 or Recov%) |
| --- | --- | --- | --- |
| `point1` | 6,640.6 ops/s · 68.02 µs · 0.3474 ms | 8,907.3 ops/s · 49.25 µs · 0.4065 ms | 8,914.1 ops/s · 49.34 µs · 0.3996 ms |
| `point2` | 12,688.2 ops/s · 43.35 µs · 0.3644 ms | 12,885.4 ops/s · 42.18 µs · 0.4341 ms | 12,793.8 ops/s · 41.80 µs · 0.4421 ms |
| `point4` | 23,378.1 ops/s · 35.33 µs · 0.3813 ms | 22,680.6 ops/s · 35.55 µs · 0.4892 ms | 23,004.1 ops/s · 35.36 µs · 0.4846 ms |
| `point8` | 37,039.8 ops/s · 35.88 µs · 0.4462 ms | 39,403.6 ops/s · 37.43 µs · 0.6662 ms | 39,301.7 ops/s · 37.33 µs · 0.6624 ms |
| `point16` | 50,373.3 ops/s · 49.19 µs · 0.7573 ms | 57,189.2 ops/s · 47.05 µs · 0.7528 ms | 57,660.5 ops/s · 46.83 µs · 0.7540 ms |
| `batch16-w16` | 262,092.3 ops/s · 7.56 µs · 2.3518 ms | 439,527.9 ops/s · 6.90 µs · 1.0390 ms | 429,414.3 ops/s · 7.04 µs · 1.0390 ms |
| `batch64-w8` | 543,846.9 ops/s · 4.31 µs · 1.3457 ms | 608,693.4 ops/s · 3.78 µs · 1.4250 ms | 607,993.8 ops/s · 3.79 µs · 1.4374 ms |
| `batch64-point1` (recovery) | 6,808.7 ops/s · 66.72 µs · 102.91% | 4,340.3 ops/s · 57.80 µs · 48.20% | 4,569.3 ops/s · 55.60 µs · 51.14% |
| `point8-point1` (recovery) | 6,887.1 ops/s · 64.91 µs · 103.79% | 8,973.1 ops/s · 49.23 µs · 97.90% | 4,427.3 ops/s · 56.04 µs · 49.17% |

## Next Action

Re-run the 150-run same-host qualification with `--features bench` enabled (so `TOYKV_WAL_V8_DATA_BACKEND=adaptive` actually selects `WalV8DataBackendKind::Adaptive`) and `TOYKV_WAL_V8_ADAPTIVE_DIAG` unset.
