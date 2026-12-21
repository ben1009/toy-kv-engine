# RFC 039 / #763 — 3-Arm Zero-Env `NativeAsync` Default Acceptance (PR #802, Z3 1 SSD)

3-arm acceptance suite at merged commit `59c928e15d426c9c3c91269a7d6951cebe7025b8` ([PR #802](https://github.com/ben1009/toy-kv-engine/pull/802)), verifying that eligible V8 Parallel WALs now default to **`NativeAsync`** (`WorkerLocal`, `Short`, `EventDriven` 5 µs retry, `writev=16`, `drain_cap=Some(0)` on `io_uring`) with **zero `TOYKV_*` environment variables**.

- **`arm_a` (explicit `caller`)**: `TOYKV_WAL_V8_DURABILITY_MODE=caller`
- **`arm_b` (explicit `native_async`)**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`
- **`arm_c` (zero-env new default)**: **zero** `TOYKV_*` environment variables set

No other `TOYKV_*` tunables (`W`, `P`, `EXTENT_LOOKAHEAD`, `writev`, `drain_cap`) were set on any arm, so every cell tests pure out-of-the-box defaults.

All 74 runs ran on one `z3-highmem-16-highlssd` (`us-east1-b`, single clean `ext4` `/dev/nvme1n1`, Linux `7.0.0-1021-gcp`), `taskset -c 0-15`, PITR V8 Parallel, 8 Tokio workers, 1,024-byte values, and no compaction.

## Binary Provenance

- Source commit: `59c928e15d426c9c3c91269a7d6951cebe7025b8` (clean `REPO_DIR` verified before build; inherited `TOYKV_*` env stripped before every run).
- `write-perf-formal` (`--release --no-default-features`): built in `51.31s`, SHA-256 `da19f2c5c1bd5d72ac096fc73323049d61a7d8467e9b765912223de2a78f9262` (**re-hashed before every formal run** and verified in `run-metadata.json`).
- `write-perf-diag` (`--release --features bench`): built in `44.23s`, SHA-256 `7036f8a0620927beb11321a430ae35f989089dba04a8f9fe6342bce349519857` (**re-hashed before every diagnostic run** and verified in `run-metadata.json`).

## Suite 1: 3-Arm Formal Release Matrix (72 runs)

3 Latin-square reps (`[A,B,C]`, `[B,C,A]`, `[C,A,B]`) across 8 cells.

| Cell | `arm_a` (`caller`) TPS | `arm_b` (`native_async`) TPS | `arm_c` (zero-env) TPS | `C vs A` | `C vs B` | `arm_a` P99 (µs) | `arm_b` P99 (µs) | `arm_c` P99 (µs) | `arm_c` CPU µs/put | Process NVMe MiB/s (`A / B / C`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c1_point` | 5,580.4 | 10,581.2 | 9,281.4 | **1.66×** (+66.3%) | −12.28% | 207.4 | 193.5 | 222.3 | 65.42 | 142.6 / 166.3 / 146.0 |
| `c16_point` | 41,812.4 | 82,160.0 | **81,929.5** | **1.96×** (+96.0%) | −0.28% | 575.8 | 485.3 | 494.8 | 33.62 | 239.1 / 667.1 / 664.2 |
| `c128_point` | 10,979.2 | 123,489.8 | **121,855.1** | **11.10×** (+1,009.9%) | −1.32% | 16,610.1 | 1,414.0 | 1,456.3 | 36.46 | 76.8 / 928.1 / 921.7 |
| `c256_point` | 3,548.6 | 122,086.5 | **120,989.6** | **34.10×** (+3,309.5%) | −0.90% | 92,267.1 | 2,517.1 | 2,725.7 | 36.27 | 25.2 / 922.7 / 913.3 |
| `c512_point` | 1,339.5 | 120,823.2 | **121,117.5** | **90.42×** (+8,942.0%) | +0.24% | 463,815.5 | 4,645.3 | 4,791.3 | 37.52 | 9.5 / 910.6 / 911.2 |
| `batch64` | 1,307,964.0 | 1,267,893.0 | 1,280,446.9 | 0.98× (−2.1%) | +0.99% | 1,027.8 | 1,110.5 | 1,096.9 | 4.55 | 930.2 / 914.1 / 935.6 |
| `mixed` | 143,888.9 | 157,745.5 | **159,884.8** | **1.11×** (+11.1%) | +1.36% | 667.3 | 535.4 | 519.3 | 16.01 | 497.2 / 585.8 / 586.2 |
| `rotation_c256` | 3,421.5 | 123,745.1 | **121,767.1** | **35.59×** (+3,458.9%) | −1.60% | 95,458.1 | 2,587.9 | 2,602.5 | 36.04 | 24.3 / 912.7 / 909.7 |

Notes:
- **Zero-env (`arm_c`) matches explicit `native_async` (`arm_b`)** within **−1.60% to +1.36%** across all 7 multi-threaded cells (`c16`, `c128`, `c256`, `c512`, `batch64`, `mixed`, `rotation_c256`).
- **`c1_point` per-rep TPS**: `arm_a` = `[5,629.0, 5,412.7, 5,699.5]`, `arm_b` = `[10,564.6, 10,416.4, 10,762.5]`, `arm_c` = `[8,405.4, 10,634.5, 8,804.3]`. Even with two reps in the bimodal `8.4–8.8K` C1 band previously observed in #799/#801, `arm_c` is **1.66× faster** than `arm_a` (`caller`).
- **`rotation_c256`** used `--target-sst-size 8388608 --memtable-limit 2` (`128,000` puts, ~16 WAL segment rotations per run; ~1.2 s wall time for `arm_b`/`arm_c` vs ~35–39 s for `arm_a`).
- **Why `c128/c256/c512` sit at ~121–123K TPS here vs ~198–251K TPS in #801**: this suite intentionally left all tuning env vars unset, so `W` defaulted to `32` (`DEFAULT_PARALLEL_INFLIGHT_TICKETS = 32` in `kv-engine/src/wal/v8/parallel.rs:54`), `P` defaulted to `4`, and `EXTENT_LOOKAHEAD` stayed at its default rather than the explicit `W=256/512, P=16, EXTENT_LOOKAHEAD=1` used in #801.

## Suite 2: Diagnostic Config-Equivalence Check (`C=128`, 2 runs)

Built with `--release --features bench` (1 run `arm_b`, 1 run `arm_c`, `128,000` puts).

| Arm | TPS | `worker_fsync_mode` | `worker_data_writev_max_iovecs` | `worker_data_writev_sqe_count` | `worker_durability_ready_drain_cap_hits` | `worker_durability_completion_count` |
|---|---:|---|---:|---:|---:|---:|
| `arm_b` (`native_async`) | 115,501.5 | `io_uring` | **16** | 30,748 | 12,495 | 9,211 |
| `arm_c` (zero-env) | 115,037.7 | `io_uring` | **16** | 30,224 | 12,427 | 9,170 |

`arm_b` and `arm_c` resolved identical effective configurations (`io_uring`, `writev=16`, `drain_cap=0` active with ~12.4K hits, TPS within 0.40%).

## Observed Whole-Process I/O Metadata

`nvme_process_mib_per_s` divides subprocess-bracketed `/proc/diskstats` written bytes by full subprocess `wall_s` (including DB open/close), measuring whole-process average write rate rather than benchmark-only device bandwidth.

## Reproduction and Integrity Verification

- Runner: [scripts/run_zero_env_na_z3.py](scripts/run_zero_env_na_z3.py) (pinned to `59c928e15d426c9c3c91269a7d6951cebe7025b8`, clean-repo check, SHA+feature keyed cache, per-run binary SHA-256 re-hash before execution, `TOYKV_*` env sanitization, strict CLI arg validation, `BaseException` interrupt handling, stale `runs.csv` unlink on empty recompute).
- Metadata & data: [builds.json](builds.json), [host-metadata.json](host-metadata.json), [plan.json](plan.json), [runs.csv](runs.csv), [summary.json](summary.json), [remote-exit.json](remote-exit.json).
- Raw archive SHA-256: `2f7e19d38849fafcc492c7bf7b06a41217ddf5e7dba25148a8206c854957c202` (`zero-env-na-z3-results.tar.gz`, retained off-repo because it contains per-run `runs/<run_id>/` logs and not committed to git; verified locally with `sha256sum -c zero-env-na-z3-results.tar.gz.sha256` → `OK`).
- Recompute command (with extracted raw archive): `python3 scripts/run_zero_env_na_z3.py --recompute <extracted>/zero-env-na-z3 <out_dir>`.
- Integrity verification: `summary.json` `complete: true` (`74/74`), `remote-exit.json` `failed: false` (`runs_started: 74`), `--recompute` verified all 74 runs (`run_id`, `sha`, `arm`, `exit_code == 0`, `binary_sha256`, `ops == expected_ops`, exact `toykv_env` match: `arm_c` empty, `arm_b` only `native_async`, `arm_a` only `caller`).
- After local verification, Terraform destroyed all 5 temporary GCP resources and `gcloud` inventory checks confirmed `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
