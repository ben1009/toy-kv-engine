# RFC 041 PR #943 Paired Z3 A/B Report — Owned-Buffer Multi-Lane Async Point Publication (2026-12-29)

Clean 44-run same-host single-NVMe paired A/B comparing `main` immediately
before and after PR #943 (`perf: reuse owned buffers for multi-lane async point
publication`), with `L=2, W=256/lane (W_total=512), P=4` held fixed.

- **Arm `A` (baseline)**: `a8534a0c53f068285d3f816c57f582f4f4ae3e17`
- **Arm `B` (PR #943)**: `c3cbba9346436a20b826a9dccdd82a4bb09e6959`
- **Matrix**: 44 runs total, zero source patches (`source_patch_sha256: null`):
  - `release_ab`: `C512`, `C1024`, `C2048` × 2 arms × 4 counterbalanced rounds
    = **24 runs** (`--no-default-features`, `--measurement-secs 2`)
  - `stage_ab`: `C1024` × `bench_off`, `memtable_publish_total`,
    `memtable_copy_bytes` × 2 arms × 3 counterbalanced rounds = **18 runs**
    (`--features bench`, `sample_every = 256`, `--measurement-secs 2`)
  - `perf_ab`: `C1024` × 2 arms = **2 runs** (`release_fp`,
    `--measurement-secs 3`, `0.35s` delay, `2.2s` `perf record` at `997 Hz`
    `--call-graph fp`)
- **Archive**: verified off-repo (`pr943-ab-z3.tgz`, 444 KiB, SHA-256
  `07723daeab60b3a8dba9e8ed7ce75ba8d862c4ef61e2dfe78384461bd36acae4`),
  `summary.json` `complete: true` (`44/44`), `remote-exit.json` `failed: false`,
  all 44 `{result.json, run-metadata.json}` pairs verified with `rc = 0`.
- **Sample quality**: **0 dropped probe samples** across all 12 probe runs
  (`8,301–8,395` pooled samples per cell) and **0 lost `perf` samples** across
  both captures (`17K` samples each).

## Executive Summary

**PR #943 cleanly delivers the exact `~1.03 µs` MemTable publication, `malloc`,
and RSS savings predicted by PR #942 — but does NOT increase throughput and
slightly raises P99 (`+0.84%` to `+4.28%`).**

1. **The targeted allocation & copy cost was eliminated end-to-end**:
   - `memtable_copy_bytes` dropped **`1,038.46 → 127.83 ns` (`−910.63 ns`,
     `−87.69%`; `p50 744.0 → 126.0 ns`, `p99 6,030.76 → 174.0 ns`)**. As noted
     during PR #943 review, this probe now wraps ownership transfer and sits at
     the measurement floor.
   - `memtable_publish_total` dropped **`4,585.71 → 3,555.69 ns`
     (`−1,030.02 ns`, `−22.46%`; `p50 4,223.0 → 3,422.5 ns`,
     `p99 11,752.9 → 7,595.6 ns`, `−35.4%`)**.
   - In frame-pointer `perf`, **`malloc` dropped `2.90% → 2.13%` (`−0.77 pp`,
     `−26.6%`)**, `box_new_uninit` dropped **`1.20% → 0.61%`** (eliminating
     `bytes::bytes::Shared` inside `MemTable::publish_raw_batch` from `malloc`'s
     caller tree), and **`cfree` dropped `0.52% → 0.39%` (`−0.13 pp`)**.
   - **Peak RSS fell `−2.82%` to `−4.08%`** (`−27.6` to `−39.7 MiB`) in **every**
     cell (`7/7`).
   - **Total Tokio worker CPU fell `−0.89%` to `−2.23%`** in **every** cell
     (`7/7`), and `process_cpu_us_per_op` improved on `C1024` (`−0.56%`, `3/4`
     wins), `C2048` (`−1.00%`, `4/4` wins), all 3 `stage_ab` modes (`−0.33%` to
     `−0.53%`), and `perf_fp` (`−1.71%`).
2. **Yet headline TPS stayed on a `~388k` plateau across `C512–C2048`, and P99
   regressed consistently across nearly every pair**:
   - `release_ab` TPS: **`C512 −1.40%` (`1/4` wins)**, **`C1024 −0.20%` (`1/4`
     wins)**, **`C2048 −0.12%` (`2/4` wins)**.
   - `release_ab` P99: **`C512 +4.28%` (`4/4` worse, `0/4` wins)**, **`C1024
     +2.24%` (`4/4` worse, `0/4` wins)**, **`C2048 +0.84%` (`3/4` worse, `1/4`
     wins)** — **`11/12` Release pairs worse**.
   - `stage_ab` (`C1024`) P99 rose `+1.80%` to `+2.99%` (**`9/9` pairs worse**,
     `3/3` in every mode); `perf_ab` (`C1024`) P99 rose `+3.61%` (`4.849 →
     5.024 ms`, **`1/1` pair worse**).
   - While different build/instrumentation modes cannot be pooled into a single
     statistical significance test, **`21/22` pairs trending worse on P99** is
     directionally consistent and warrants dedicated diagnosis rather than being
     dismissed as noise.
3. **Observed signals & working hypotheses (not proven root cause)**:
   - `wal-io-worker` utilization stayed flat (`160.97% → 161.57%` at `C1024`,
     `155.68% → 156.89%` at `C2048`, `173.59% → 173.70%` at `C512`).
   - In the single-run `perf_ab` capture (`n = 1` per arm), `malloc`
     (`−0.77 pp`), `futex::Mutex::lock_contended` (`−0.40 pp`, `1.88% →
     1.48%`), and `Semaphore::add_permits_locked` (`−0.33 pp`, `0.99% → 0.66%`)
     fell in `B`, while relative sample shares rose for:
     - `WalV8AsyncResourceCreditFuture::poll`: **`1.18% → 1.68%` (`+0.50 pp`)**
     - `RawTable<(u64, CreditGrant)>::remove_entry`: **`<0.20% → 0.27%`**
     - `parking_lot::RawMutex::lock_slow`: **`5.19% → 5.38%` (`+0.19 pp`)**
     - `SkipList::search_position`: **`5.07% → 5.22%` (`+0.15 pp`)**
     - `libc.so.6` `0x19838d` (inside `SkipList::insert_internal`): **`3.27% →
       3.64%` (`+0.37 pp`)**
   - Because each arm has only one `perf` capture and total Tokio CPU fell
     (`937.37% → 916.48%`, `−2.23%`), higher *relative sample share* does
     **not** prove higher *absolute* CPU cost, nor does it prove Credit is the
     throughput bottleneck.
   - **Working hypothesis to test next**: because `MemTable::publish_raw_batch`
     runs **after** `wait_durable_async()`, trimming `1.03 µs` there lowers CPU
     and RSS cleanly without lifting the `~388k TPS` steady-state plateau —
     possibly because the credit/ticket window or `wal-io-worker` durability
     cadence caps concurrency ahead of post-durability publication.
4. **Keep PR #943 and diagnose the `~388k TPS` plateau before touching
   SkipList**:
   - Keep PR #943 for its verified `−2.8%` to `−4.1%` RSS, `−0.56%` to `−1.00%`
     CPU/op at `C1024`/`C2048`, `−22.5%` MemTable publish latency, and `−26.6%`
     `malloc` share.
   - Next diagnostic experiment: hold `L=2, P=4` fixed and sweep total ticket
     window `W = 256 / 512 / 1024 / 2048` (`128 / 256 / 512 / 1024` per lane;
     already supported by `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS`), collecting
     credit wait, actual inflight, tickets/group, `fsync`/op, Worker CPU, SSD
     bandwidth, and QD before choosing between Credit, Group Commit, or
     SkipList optimization.

## 1. Release A/B (`--no-default-features`, 4 Counterbalanced Rounds per Cell)

| Cell | Arm | TPS Mean | Δ TPS (Wins) | P50 (ms) | P99 (ms) | Δ P99 (Wins) | P99.9 (ms) | CPU µs/op | Δ CPU/op (Wins) | RSS (MiB) | Δ RSS | WAL % | Tokio Sum % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512` | `A` | 389,371.8 | - | 1.252 | 2.499 | - | 3.267 | 29.290 | - | 971.9 | - | 173.59% | 940.38% |
| `C512` | `B` | 383,909.7 | **-1.40%** (1/4) | 1.264 | 2.606 | **+4.28%** (0/4) | 3.369 | 29.490 | +0.68% (1/4) | 932.2 | **-4.08%** | 173.70% | 931.57% |
| `C1024` | `A` | 388,123.5 | - | 2.555 | 4.501 | - | 5.251 | 29.507 | - | 973.1 | - | 160.97% | 960.04% |
| `C1024` | `B` | 387,352.7 | -0.20% (1/4) | 2.546 | 4.602 | **+2.24%** (0/4) | 5.379 | 29.342 | **-0.56%** (3/4) | 944.7 | **-2.92%** | 161.57% | 951.53% |
| `C2048` | `A` | 386,834.0 | - | 5.271 | 9.569 | - | 10.682 | 29.472 | - | 979.0 | - | 155.68% | 961.29% |
| `C2048` | `B` | 386,361.4 | -0.12% (2/4) | 5.275 | 9.649 | +0.84% (1/4) | 10.638 | 29.177 | **-1.00%** (4/4) | 951.4 | **-2.82%** | 156.89% | 946.97% |

## 2. Single-Stage MemTable Probes (`--features bench`, `C1024`, 3 Rounds)

### Run-Level Metrics

| Mode | Arm | TPS Mean | Δ TPS (Wins) | P99 (ms) | Δ P99 (Wins) | CPU µs/op | Δ CPU/op (Wins) | RSS (MiB) | Δ RSS | Tokio Sum % | Δ Tokio |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bench_off` | `A` | 354,711.8 | - | 4.886 | - | 32.709 | - | 895.2 | - | 971.47% | - |
| `bench_off` | `B` | 351,079.7 | -1.02% (1/3) | 5.003 | +2.40% (0/3) | 32.591 | -0.36% (2/3) | 862.0 | **-3.70%** | 954.73% | **-1.72%** |
| `memtable_copy_bytes` | `A` | 355,457.7 | - | 4.834 | - | 32.620 | - | 896.8 | - | 970.01% | - |
| `memtable_copy_bytes` | `B` | 353,131.3 | -0.65% (1/3) | 4.921 | +1.80% (0/3) | 32.447 | -0.53% (3/3) | 866.8 | **-3.34%** | 958.03% | **-1.24%** |
| `memtable_publish_total` | `A` | 357,207.7 | - | 4.845 | - | 32.575 | - | 900.7 | - | 974.67% | - |
| `memtable_publish_total` | `B` | 354,633.0 | -0.72% (0/3) | 4.990 | +2.99% (0/3) | 32.468 | -0.33% (2/3) | 870.5 | **-3.35%** | 964.76% | **-1.02%** |

### Pooled Stage Durations (ns, `sample_every = 256`, `0` Dropped Samples)

| Stage | Arm | Samples | Mean | Δ Mean | P50 | P90 | P99 | Min | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `memtable_copy_bytes` | `A` | 8,355 | 1,038.46 | - | 744.0 | 1,612.2 | 6,030.76 | 243.0 | 25,144.0 |
| `memtable_copy_bytes` | `B` | 8,301 | **127.83** | **−910.63 ns (−87.69%)** | **126.0** | 148.0 | **174.0** | 38.0 | 8,158.0 |
| `memtable_publish_total` | `A` | 8,395 | 4,585.71 | - | 4,223.0 | 6,002.2 | 11,752.9 | 2,050.0 | 35,904.0 |
| `memtable_publish_total` | `B` | 8,336 | **3,555.69** | **−1,030.02 ns (−22.46%)** | **3,422.5** | 4,422.0 | **7,595.6** | 1,576.0 | 17,626.0 |

## 3. Frame-Pointer `perf` Comparison (`C1024`, `release_fp`, `997 Hz`, `0` Lost Samples)

- **Arm `A`**: `363,774.2 TPS`, `P99 4.849 ms`, `31.023 µs/op`, `RSS 1,351.2 MiB`, `Tokio 937.37%`, `4,104,292 B` `perf.data` (`17K` samples, `~18.04B` event count).
- **Arm `B`**: `362,256.4 TPS` (`−0.42%`), `P99 5.024 ms` (`+3.61%`), `30.494 µs/op` (`−1.71%`), `RSS 1,309.8 MiB` (`−3.07%`), `Tokio 916.48%` (`−2.23%`), `3,981,988 B` `perf.data` (`17K` samples, `~17.57B` event count).

| Symbol (`tokio-rt-worker` unless noted) | Arm `A` | Arm `B` | Δ (pp) | Notes |
| --- | ---: | ---: | ---: | --- |
| `malloc` (`libc.so.6`) | **2.90%** | **2.13%** | **−0.77** | `box_new_uninit` `1.20% → 0.61%`; `bytes::Shared` in `publish_raw_batch` eliminated |
| `futex::Mutex::lock_contended` | 1.88% | 1.48% | **−0.40** | `tokio::sync::notify::Waiter` list contention |
| `batch_semaphore::Semaphore::add_permits_locked` | 0.99% | 0.66% | **−0.33** | Preparation permit release |
| `publish_commit_ts_async::{closure#0}` | 2.00% | 1.71% | −0.29 | Ordered MVCC publication |
| `KvEngine::put_async::{closure#0}` | 2.65% | 2.40% | −0.25 | Outer async wrapper |
| `batch_semaphore::Acquire::poll` | 1.16% | 0.93% | −0.23 | Preparation permit wait |
| `cfree` (`libc.so.6`) | 0.52% | 0.39% | **−0.13** | Fewer per-op frees |
| `realloc` (`libc.so.6`) | 0.69% | 0.55% | −0.14 | Fewer reallocs |
| `InlineOrDetach<KvEngine::put_async>` | 5.48% | 5.44% | −0.04 | Unchanged |
| `_blake3_compress_in_place_avx512` | 5.91% | 5.97% | +0.06 | Unchanged |
| `SkipList::search_position` | 5.07% | 5.22% | +0.15 | Slightly larger share of smaller CPU total |
| `crc32fast::baseline::update_fast_16` | 1.46% | 1.62% | +0.16 | Scalar CRC32 path |
| `parking_lot::RawMutex::lock_slow` | 5.19% | 5.38% | **+0.19** | Slightly higher lock-slow share |
| `WalV8FrameJob::finish` | 1.08% | 1.34% | +0.26 | Frame finish wrapper |
| `RawTable<(u64, CreditGrant)>::remove_entry` | <0.20% | 0.27% | **+0.27** | Entered top table in `B` |
| `libc.so.6` `0x19838d` (`SkipList::insert_internal`) | 3.27% | 3.64% | **+0.37** | Inside `publish_raw_batch` |
| `WalV8AsyncResourceCreditFuture::poll` | **1.18%** | **1.68%** | **+0.50** | Biggest increase in `B` |

## Host, Builds & Cleanup

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,660 KiB RAM) |
| Kernel / `perf` | `7.0.0-1022-gcp` (`x86_64`) / `perf version 7.0.14` |
| Storage | Single NVMe `/dev/nvme1n1` (`ext4 rw,noatime`, mdadm RAID0 stopped and reformatted prior to runs) |
| Workload | `wal_async_point`, `L=2`, `W=256/lane` (`W_total=512`), `P=4`, `--tokio-threads 12`, `--value-size 1024`, `--pitr-max-segment-bytes 1 GiB`, `--target-sst-size 2 GiB`, `--compaction none`, `--memtable-limit 8`, `--latency-sample-every 10`, `--warmup-secs 0` |
| `A_release` / `B_release` | `bac00d505e63` (`54.61 s`) / `12969cdb68f5` (`36.57 s`) |
| `A_bench` / `B_bench` | `d28303864de9` (`47.79 s`) / `ac8f01268817` (`40.78 s`) |
| `A_release_fp` / `B_release_fp` | `695457f784e5` (`48.55 s`) / `2488314ac10b` (`40.59 s`) |
| Default toolchain | `host-metadata.json` recorded `rustc 1.101.0` before Cargo auto-installed repo-pinned `nightly-2026-12-01` (`1.102.0-nightly`) |
| Cloud lifecycle | Isolated VPC/subnet with `/32` SSH rule; destroyed cleanly via `terraform destroy` (`5 destroyed`) after local archive verification; all 6 `gcloud` resource checks returned empty |

## Caveats

1. `memtable_copy_bytes` in Arm `B` no longer copies key/value buffers — it
   measures `(key, value)` ownership transfer plus probe overhead (`~128 ns`).
2. `perf_ab` runs have `n = 1` per arm at a 3s measurement window (keeping
   under M1's non-rotating 1 GiB/lane cap), so treat small `±0.1–0.2 pp`
   symbol deltas carefully; the `−0.77 pp` `malloc` drop and `+0.50 pp`
   `WalV8AsyncResourceCreditFuture::poll` rise are the clearest shifts.
3. All `release_ab` runs used `2s` windows, matching PR #942; the `C512` `−1.40%`
   TPS delta is `1/4` wins and warrants caution before treating `−1.4%` as a
   large structural regression versus tail/scheduling shift under faster
   post-durability turnaround.

## Files in This Directory

- `README.md` — this report.
- `runs.csv`, `ab_summary.json`, `summary.json`, `host-metadata.json`,
  `builds.json`, `plan.json` — run data and provenance.
- `perf_c1024_{A,B}_flat_self.txt`, `perf_c1024_{A,B}_comm_top.txt`,
  `perf_c1024_{A,B}_callers_key.txt` — compact frame-pointer `perf` extracts.
- `run_pr943_ab_z3.py` — verbatim 44-run paired A/B runner script.
