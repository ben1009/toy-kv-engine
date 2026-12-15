# RFC 039 M3d: Ticket Window Scaling 64-Run Qualification (`c4-standard-24-lssd`, 16 vCPUs Pinned, 2026-12-15)

## Verdict & Key Finding

**Expanding `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS` (`32 -> 64 -> 128`) broke through the `~75–89K ops/s` high-concurrency ceiling on 4× Local SSD RAID-0, pushing `Async C64` to `104,994 ops/s` (`+42.83%`, `5/5` wins) and `Async C128` to `116,618 ops/s` (`+67.02%`, `5/5` wins) while cutting `P99` by `-31.91%` to `-35.67%` and `P99.9` by `-27.49%` to `-39.97%` with no consistent `w=32` regression observed (`-0.71%` paired TPS, `2/5` wins, `+0.15%` CPU/put).**

- **`Async C64`** (`--bench wal_async_point --threads 64`): jumped from **`72,834 ops/s`** (`w=32`) to **`103,459 ops/s`** (`w=64`, `+42.05%`, `5/5` wins) and **`104,994 ops/s`** (`w=128`, `+42.83%`, `5/5` wins), cutting `P99` from `2.094 ms` to `1.415 ms` (`-31.91%`) and `CPU/put` by `-1.58%` (`53.78 -> 52.78 µs`).
- **`Async C128`** (`--bench wal_async_point --threads 128`): scaled from **`69,386 ops/s`** (`w=32`) to **`101,142 ops/s`** (`w=64`, `+46.40%`, `5/5` wins) and **`116,618 ops/s`** (`w=128`, `+67.02%`, `5/5` wins), cutting `P99` from `3.460 ms` to `2.221 ms` (`-35.67%`) and `P99.9` from `4.462 ms` to `2.711 ms` (`-39.97%`), while raising NVMe write bandwidth (`elapsed_s` denominator) from `544.0` to **`835.4 MiB/s`** (`978.4 MiB/s` over `bench_s`) and `QD` from `2.47` to **`3.46`** (`4.13` over `bench_s`).
- **`Point64`** (`--bench wal_concurrent --threads 64`): improved from **`63,687 ops/s`** (`w=32`) to **`75,421 ops/s`** (`w=64`, `+16.69%`, `5/5` wins) and **`74,532 ops/s`** (`w=128`, `+16.17%`, `5/5` wins), cutting `P99` by `-21.41%` to `-21.70%` and `P99.9` by `-28.53%` to `-28.77%` with `+2.62%`–`+3.00%` `CPU/put`. Because 64 synchronous threads hold at most 64 inflight requests (`v8_inflight_tickets_max = 64` even at `w=128`), `Point64` captures its full gain at `w=64`.
- **`Window=32` Regression Control** (`Async C64`, `new` `5d785a22` vs `old` `c597ebe3`, 10 counterbalanced runs): `new` won `2/5` paired reps with `-0.71%` paired median TPS (`+0.15%` `CPU/put`, `-1.39%` `P99`, `-1.96%` `P99.9`), while the unpaired absolute median TPS differed by `-3.76%` (`68,802 -> 66,218 ops/s`) — indicating no consistent regression observed at `w=32`, rather than proof of zero regression.
- **Diagnostics (`write-perf-bench`)**: At `w=32`, ticket-full backpressure stalled `1,886` (`point64`), `4,570` (`async_c64`), and `5,100` (`async_c128`) requests (`359.9`–`704.7 ms` cumulative wait). Expanding to `w=128` eliminated all ticket-full waits (`0`), nearly doubled group-commit batching on `async_c128` (`12.79 -> 23.00` buffers/`fsync`), and halved `fsync` count (`7,816 -> 4,348`).

---

## Test Setup & Provenance

- **Commits**:
  - `OLD_SHA`: `c597ebe3` (`main` prior to PR #726)
  - `NEW_SHA`: `5d785a22c4ca06c5f953d141c2be9efabcd23a21` (`main`, PR #726)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs / 12 physical cores, Intel Granite Rapids, 4× 375 GiB Titanium Local SSDs in RAID-0 `/dev/md127`, `ext4` mounted at `/mnt/test-ssd`, `us-central1-c`)
- **CPU pinning**: `taskset -c 0-7,12-19` (8 physical cores × 2 SMT threads = 16 vCPUs, matching `c4-standard-16-lssd`)
- **Binaries**:
  - `write-perf-prod-old` (`c597ebe3`): `cargo build --release --no-default-features --package kv-engine --bin write-perf`
  - `write-perf-prod` (`5d785a22`): `cargo build --release --no-default-features --package kv-engine --bin write-perf` (no `TOYKV_BENCH_*` env vars)
  - `write-perf-bench` (`5d785a22`): `cargo build --release --features bench --package kv-engine --bin write-perf`
- **Fixed WAL env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS={32,64,128}`
- **Common `write-perf` flags**: `--path <scratch-db> --value-size 1024 --compaction none --wal --pitr --pitr-format v8 --wal-io-mode parallel --latency-sample-every 10 --output json`
- **Run Matrix (64 runs total)**:
  - **45 Formal M3d runs** (`write-perf-prod`): `point64` (`--bench wal_concurrent --threads 64 --num 100000`), `async_c64` (`--bench wal_async_point --threads 64 --tokio-threads 4 --num 100000`), `async_c128` (`--bench wal_async_point --threads 128 --tokio-threads 4 --num 100000`) × cyclic Latin square `[32, 64, 128]` shifted by `rep % 3` × 5 reps. Every run verified `params.v8_max_inflight_tickets == window`.
  - **10 Formal `w=32` Control runs** (`write-perf-prod-old` vs `write-perf-prod`): `async_c64` at `w=32`, counterbalanced × 5 reps.
  - **9 Diagnostic runs** (`write-perf-bench --wal-sync-diagnostics`): `point64`, `async_c64`, `async_c128` × `32, 64, 128` × 1 rep.
- **Raw archive verification**: `64/64` completed (`summary.json`: `complete: true`, `remote-exit.json`: `failed: false`), archive SHA-256 `a13399956341a4c852d0a72a251370759b5f3d4a503fb687b4036e5e38cf80c3`.

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 64 runs and `/proc/diskstats` metrics (`nvme0n1`–`nvme3n1` aggregated)
- [`summary_medians.csv`](summary_medians.csv) — 5-rep medians and paired per-rep deltas
- [`diag_summary.csv`](diag_summary.csv) — all 9 diagnostic runs (`write-perf-bench`)

---

## Formal M3d Performance Results (45 Runs, `write-perf-prod`)

Values are 5-rep medians; deltas are medians of per-rep paired percentage changes vs `w=32`. `BW` and `QD` below use `elapsed_s` (matching M3c's unified accounting window); `runs.csv` and `summary_medians.csv` also report `bench_s = ops / ops_per_sec` columns (`nvme_bw_bench_mibs`, `nvme_qd_bench`).

| Workload | Window | TPS (ops/s) | TPS Delta (Wins) | CPU/put (µs) | CPU Delta | P50 (ms) | P99 (ms) | P99 Delta | P99.9 (ms) | P99.9 Delta | BW (MiB/s) | IOPS | QD | Write (KiB/put) |
| :--- | :---: | ---: | :---: | ---: | :---: | ---: | ---: | :---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `point64` | 32 | 63,687 | — | 58.04 | — | 0.819 | 3.124 | — | 4.393 | — | 518.7 | 51,515 | 2.27 | 9.150 |
| `point64` | 64 | **75,421** | **`+16.69%`** (5/5) | 59.77 | `+2.62%` | 0.723 | **2.426** | `-21.41%` | **3.001** | `-28.77%` | 607.3 | 58,396 | 2.41 | 8.980 |
| `point64` | 128 | 74,532 | `+16.17%` (5/5) | 59.72 | `+3.00%` | 0.724 | 2.421 | `-21.70%` | 3.047 | `-28.53%` | 583.0 | 55,127 | 2.62 | 8.972 |
| `async_c64` | 32 | 72,834 | — | 53.78 | — | 0.782 | 2.094 | — | 2.626 | — | 578.3 | 49,534 | 2.47 | 8.953 |
| `async_c64` | 64 | **103,459** | **`+42.05%`** (5/5) | **52.68** | `-1.77%` | 0.543 | 1.452 | `-30.71%` | **1.881** | `-27.95%` | 752.5 | 57,544 | 2.78 | 8.718 |
| `async_c64` | 128 | **104,994** | **`+42.83%`** (5/5) | 52.78 | `-1.58%` | **0.538** | **1.415** | **`-31.91%`** | 1.904 | `-27.49%` | 775.3 | 58,679 | 2.74 | 8.712 |
| `async_c128` | 32 | 69,386 | — | 53.80 | — | 1.782 | 3.460 | — | 4.462 | — | 544.0 | 46,854 | 2.47 | 8.954 |
| `async_c128` | 64 | **101,142** | **`+46.40%`** (5/5) | 53.90 | `+0.09%` | 1.218 | 2.424 | `-34.66%` | 3.183 | `-31.18%` | 739.5 | 55,105 | 2.77 | 8.724 |
| `async_c128` | 128 | **116,618** | **`+67.02%`** (5/5) | 54.28 | `+1.16%` | **1.077** | **2.221** | **`-35.67%`** | **2.711** | **`-39.97%`** | **835.4** | **61,712** | **3.46** | **8.587** |

---

## Window=32 Regression Control (10 Runs, `async_c64`)

Counterbalanced `write-perf-prod-old` (`c597ebe3`) vs `write-perf-prod` (`5d785a22`) at `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=32`:

| Variant | Commit | TPS (ops/s) | TPS Delta (Wins) | CPU/put (µs) | CPU Delta | P50 (ms) | P99 (ms) | P99 Delta | P99.9 (ms) | P99.9 Delta |
| :--- | :---: | ---: | :---: | ---: | :---: | ---: | ---: | :---: | ---: | :---: |
| `old` | `c597ebe3` | 68,802 | — | 53.39 | — | 0.845 | 2.240 | — | 2.704 | — |
| `new` | `5d785a22` | 66,218 | `-0.71%` (2/5) | 53.60 | `+0.15%` | 0.868 | 2.278 | `-1.39%` | 2.721 | `-1.96%` |

---

## Diagnostic Runs (9 Runs, `write-perf-bench --wal-sync-diagnostics`)

Single-rep (`rep=0`) diagnostic runs are directional only and are reported separately from the unprofiled production runs above:

| Workload | Window | TPS (ops/s) | `max_tkt` | `avg_occ` | `full_req` / `full_cnt` | `full_wait` (ms) | `grp_max` | `fsyncs` | `bufs/fsync` | Group Sizes (`1 / 2 / 3-4 / 5-8`) |
| :--- | :---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: | :---: |
| `point64` | 32 | 58,920 | 32 | 17.71 | `1,886 / 1,886` | 359.91 | 30 | 10,460 | 9.56 | `76,873 / 5,208 / 2,440 / 738` |
| `point64` | 64 | 67,026 | 64 | 23.54 | `0 / 0` | 0.00 | 38 | 9,134 | 10.95 | `76,549 / 4,926 / 2,354 / 897` |
| `point64` | 128 | 67,436 | 64 | 23.34 | `0 / 0` | 0.00 | 47 | 9,165 | 10.91 | `76,182 / 5,061 / 2,313 / 931` |
| `async_c64` | 32 | 76,161 | 32 | 22.45 | `4,570 / 4,570` | 554.27 | 29 | 7,998 | 12.50 | `80,065 / 4,425 / 1,965 / 695` |
| `async_c64` | 64 | 88,787 | 64 | 38.84 | `0 / 0` | 0.00 | 53 | 5,147 | 19.43 | `74,315 / 4,423 / 2,205 / 1,363` |
| `async_c64` | 128 | 93,968 | 64 | 37.88 | `0 / 0` | 0.00 | 52 | 5,335 | 18.74 | `73,457 / 4,532 / 2,240 / 1,444` |
| `async_c128` | 32 | 67,353 | 32 | 22.64 | `5,100 / 5,100` | 704.72 | 30 | 7,816 | 12.79 | `81,862 / 4,063 / 1,706 / 657` |
| `async_c128` | 64 | 91,214 | 64 | 38.18 | `1,633 / 1,633` | 296.07 | 58 | 5,368 | 18.63 | `73,715 / 4,419 / 2,243 / 1,428` |
| `async_c128` | 128 | 108,470 | 128 | 58.74 | `0 / 0` | 0.00 | 104 | 4,348 | 23.00 | `68,686 / 4,401 / 2,352 / 2,050` |

### Caveats & Scope Boundaries

1. **Short `< 2 s` 100k-put run durations**: Each run lasted only `0.97–1.89 s` (`elapsed_s`) because V8 segment rotation under sustained load is still deferred; long-term steady-state stability (`>= 30 s`) and cross-segment rotation behavior remain unverified and are required before changing the production default (`32`).
2. **Single-rep outliers in formal runs**:
   - `formal_async_c64_w64_rep3`: `CPU/put` spiked to `107.07 µs` (~2× the `52.53–52.75 µs` across the other 4 reps), with `83,130 ops/s`, `P99 1.822 ms`, and `P99.9 2.418 ms`.
   - `formal_async_c128_w128_rep1`: `P99.9` spiked to `6.520 ms` (`+59.34%` vs paired `w=32` `rep1` `4.092 ms`), whereas the other 4 reps measured `2.494–2.731 ms`.
3. **Single-rep diagnostic runs**: The 9 `write-perf-bench` runs are `rep=0` only and carry profiling overhead (`--features bench`), so they are directional attribution evidence rather than formal throughput scores.
4. **Synchronous `point64` concurrency cap**: With 64 synchronous writer threads, at most 64 tickets can be in flight simultaneously (`v8_inflight_tickets_max = 64` at `w=128`), explaining why `point64` gains level off at `w=64`.
5. **Production default remains `32`**: `DEFAULT_PARALLEL_INFLIGHT_TICKETS` stays `32` (`TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS` opt-in `32/64/128`) pending `>= 30 s` steady-state, cross-segment rotation, and low-concurrency (`Point1`/`Point8`/`Point16`/`Point32`) regression verification, as well as a matched-hardware comparison against V7 and V8 Segment.

---

## Next Steps

1. **M3e — Ticket Window × Batch Admission** (`30` formal non-`bench` runs): Test `Point64` and `Async C128` at `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128` across `TOYKV_WAL_V8_BATCH_ADMISSION_MAX={1, 4, 8}` (`5` reps each) to determine whether removing `w=32` starvation unlocks `M3a` Batch Admission gains.
2. **Tokio worker count scan**: Sweep Tokio worker threads (`4 / 8 / 12`) on `Async C128` (`w=128`) to evaluate scheduler supply scaling.
3. **Hold `w=32` as default & defer `w=256`**: Keep `DEFAULT_PARALLEL_INFLIGHT_TICKETS=32` and defer expanding to `256` until `128` is fully utilized, validated over `>= 30 s` steady-state runs, and formally compared against V7 and V8 Segment on matched hardware.
