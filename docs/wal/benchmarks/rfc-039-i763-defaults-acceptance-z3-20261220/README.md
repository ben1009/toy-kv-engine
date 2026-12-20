# RFC 039 / #763 — Final Production-Default Acceptance (PR #800, Z3 1 SSD)

Final paired acceptance suite at merged commit `8b22ab3b993397112081c643d00f09ca3011c486` ([PR #800](https://github.com/ben1009/toy-kv-engine/pull/800)), validating the promoted `io_uring` + Worker Durability defaults (`data_writev_max_iovecs = 16`, `durability_ready_data_drain_cap = Some(0)`) against the explicit rollback configuration and checking pure zero-`TOYKV_*` execution.

- **`arm_a` (explicit rollback)**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8`, `TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP=off`.
- **`arm_b` (new defaults)**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async` (both `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` and `TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP` **unset**).
- **`arm_zero_env` (pure zero-env defaults)**: zero `TOYKV_*` environment variables set (`Caller` default path).

All 58 runs ran on one `z3-highmem-16-highlssd` (`us-east1-b`, single clean `ext4` `/dev/nvme1n1`, Linux `7.0.0-1021-gcp`), `taskset -c 0-15`, PITR V8 Parallel, 8 Tokio workers, 1,024-byte values, no compaction, `--release --no-default-features`.

## Binary Provenance

- Source commit: `8b22ab3b993397112081c643d00f09ca3011c486` (clean `REPO_DIR` verified before build; inherited `TOYKV_*` env stripped before every run).
- `write-perf-formal` (`--release --no-default-features`): SHA-256 `9513ec106edfd45c5d750be803b08b2b9022aa9e02febf5985c742ebd857509b` (reused from SHA+feature keyed cache; **re-hashed before every single run** and verified in `run-metadata.json`).

## Paired A/B Results (`arm_a` rollback vs `arm_b` new defaults, 56 runs)

| Cell | `n` | `arm_a` TPS | `arm_b` TPS | Δ vs A | Wins | `arm_a` CPU µs/put | `arm_b` CPU µs/put | `arm_a` P50 (µs) | `arm_b` P50 (µs) | `arm_a` P99 (µs) | `arm_b` P99 (µs) | `arm_a` P99.9 Mean / Max | `arm_b` P99.9 Mean / Max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c1_point` | 3 | 10,534.2 | 10,016.8 | −4.91% | 2 / 3 | 58.30 | 60.66 | 89.3 | 97.6 | 176.0 | 185.5 | 210.9 / 242.2 | 218.4 / 241.0 |
| `c16_point` | 3 | 82,198.4 | 82,552.5 | +0.43% | 2 / 3 | 33.77 | 33.94 | 178.0 | 175.2 | 401.1 | 408.5 | 460.9 / 472.3 | 468.8 / 485.4 |
| `c128_point` | 3 | 187,059.0 | **198,115.8** | **+5.91%** | **3 / 3** | 33.06 | **33.00** | 666.7 | **625.8** | 1,228.2 | **1,223.2** | 1,579.5 / 1,821.8 | **1,430.1 / 1,524.7** |
| `c256_point` | 3 | 209,478.1 | **228,729.9** | **+9.19%** | **3 / 3** | 32.25 | **31.76** | 1,208.7 | **1,074.2** | 2,256.6 | **2,242.9** | 2,816.4 / 2,893.1 | **2,703.7 / 2,801.6** |
| `c512_point` | 3 | 236,946.9 | **250,860.7** | **+5.87%** | **3 / 3** | 31.17 | **30.25** | 2,042.8 | **1,918.5** | 4,336.1 | 4,439.9 | 5,134.9 / 5,432.1 | 5,204.8 / 5,663.3 |
| `batch64` | 3 | 1,044,098.9 | 1,032,927.6 | −1.07% | 0 / 3 | 4.95 | 5.04 | 966.8 | 973.4 | 1,386.9 | **1,376.9** | 1,508.7 / 1,521.2 | 1,533.2 / 1,551.1 |
| `mixed` | 3 | 172,348.7 | **172,788.9** | **+0.26%** | 2 / 3 | 16.85 | **16.83** | 223.5 | **222.2** | 538.1 | **536.5** | 683.6 / 732.1 | **645.1 / 687.3** |
| `sustained_rot` | 4 | 210,561.6 | **225,842.5** | **+7.26%** | **4 / 4** | 32.37 | **31.54** | 1,196.6 | **1,088.2** | 2,299.6 | 2,305.3 | 2,680.5 / 2,970.6 | 2,781.2 / 3,081.3 |
| `blocking_pool` | 3 | 147,718.8 | **150,441.4** | **+1.84%** | **3 / 3** | 69.11 | **68.95** | 829.9 | **818.7** | 1,929.8 | **1,919.7** | 2,747.9 / 3,111.6 | 2,881.3 / 3,189.8 |

Notes:
- `c1_point` paired reps: `arm_a` = `[10,187.7, 10,683.6, 10,731.2]` (median `10,683.6`), `arm_b` = `[10,694.6, 10,733.9, 8,621.7]` (median `10,694.6`, won 2/3 paired reps). The −4.91% mean delta is driven by a single `8.6K` outlier in rep 3, within the same 8.6K–10.9K variance band measured in [#799](../rfc-039-i763-lowc-rotation-z3-20261220/README.md) where neither `writev=16` nor `cap=0` triggers at `C1`.
- `sustained_rot` (Multi-Rotation, cell name retained from `runs.csv`): ran with `--target-sst-size 8388608 --memtable-limit 2` (`128,000` puts, ~16 WAL segment rotations per run; ~0.7–0.8 s wall time per run — a multi-rotation test, not a long-running sustained-write test).
- `batch64` (`wal_batch_concurrent`, `C=16`, `640,000` puts, `--wal-batch-size 64`) dipped −1.07% mean while keeping P99 slightly lower (`1,386.9 → 1,376.9 µs`) and identical process NVMe write rate (`1,553.1 → 1,555.5 MiB/s`).
- `blocking_pool` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=0`) showed no regression (+1.84%, 3/3 wins).

## Zero-`TOYKV_*` Production Default Check (2 runs)

| Cell | Arm | `n` | TPS Mean | P99 (µs) | P99.9 (µs) |
|---|---|---:|---:|---:|---:|
| `zero_env_prod` | `arm_zero_env` | 2 | 10,999.6 | 16,828.7 | 19,028.4 |

Both runs executed with **zero** `TOYKV_*` environment variables (verified by `--recompute` against `run-metadata.json`), confirming the default `Caller` path executes cleanly on post-#800 commit `8b22ab3b`. Because no pre-#800 `Caller` baseline was measured in this suite, these two runs do not prove zero regression on `Caller`.

## Observed Whole-Process I/O Metadata

`nvme_process_mib_per_s` divides subprocess-bracketed `/proc/diskstats` written bytes by full subprocess `wall_s` (including DB open/close), measuring whole-process average write rate rather than benchmark-only device bandwidth:

| Cell | `arm_a` MiB/s | `arm_b` MiB/s |
|---|---:|---:|
| `c128_point` | 1,267.4 | 1,331.7 |
| `c256_point` | 1,371.0 | 1,468.8 |
| `c512_point` | 1,485.4 | 1,557.6 |
| `batch64` | 1,553.1 | 1,555.5 |
| `sustained_rot` | 1,343.4 | 1,436.7 |

## Key Takeaway

Production defaults in PR #800 reproduce the full gains from #798 and #799 (`C128` +5.91%, `C256` +9.19%, `C512` +5.87% at **250,861 TPS**, Multi-Rotation `sustained_rot` +7.26%, 100% paired win rate across all four cells) with no regressions observed on `Mixed`, `Blocking Pool`, or `C16`. This closes out the RFC 039 scheduling round; note that `NativeAsync` is not yet the global default when `TOYKV_WAL_V8_DURABILITY_MODE` is unset (`Caller` remains the current default), and the next major levers are promoting `NativeAsync` as the default for eligible V8 Parallel WALs and WAL 4 KiB page packing to reduce physical write amplification.

## Reproduction and Integrity Verification

- Runner: [scripts/run_defaults_accept_z3.py](scripts/run_defaults_accept_z3.py) (pinned to `8b22ab3b993397112081c643d00f09ca3011c486`, clean-repo check, SHA+feature keyed cache, per-run binary SHA-256 re-hash before execution, `TOYKV_*` env stripping, `BaseException` interrupt handling, stale `runs.csv` unlink on empty recompute).
- Metadata & data: [builds.json](builds.json), [host-metadata.json](host-metadata.json), [plan.json](plan.json), [runs.csv](runs.csv), [summary.json](summary.json), [remote-exit.json](remote-exit.json).
- Raw archive SHA-256: `34ce4c87163ecd5b1f1a84576ccbef81c141e82d52a411e69168f1750ffe7a0b` (`defaults-accept-z3-results.tar.gz`, retained off-repo because it contains per-run `runs/<run_id>/` logs and not committed to git; verified locally with `sha256sum -c defaults-accept-z3-results.tar.gz.sha256` → `OK`).
- Recompute command (with extracted raw archive): `python3 scripts/run_defaults_accept_z3.py --recompute <extracted>/defaults-accept-z3 <out_dir>`.
- Integrity verification: `summary.json` `complete: true` (`58/58`), `remote-exit.json` `failed: false` (`runs_started: 58`), `--recompute` verified all 58 runs (`run_id`, `sha`, `arm`, `exit_code == 0`, `binary_sha256`, `ops == expected_ops`, `arm_zero_env` empty `toykv_env`, `arm_b` unset `writev` & `drain_cap`).
- After local verification, Terraform destroyed all 5 temporary GCP resources and `gcloud` inventory checks confirmed `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
