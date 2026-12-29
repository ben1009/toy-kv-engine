# RFC 041 Z3 C1024 Single-Stage Producer/MemTable Attribution & Frame-Pointer `perf` Report (2026-12-29)

Clean 92-run single-NVMe experiment on `main` commit
`2d5d8e424cbffb4e5a982942eb0680df8dd9299d` (immediately after PR #941, which
added `#[cfg(feature = "bench")]` single-stage monotonic producer/MemTable
probes, generation-fenced stage switches, and forwarded `WriteProfile` to
multi-lane V8 owners).

- **Matrix**: 92 runs total at `C1024` (`90` formal runs: 3 counterbalanced
  rounds × 2 arms `B/E` × 15 modes [`release`, `bench_off`, 13 independent
  single-stage probes at `sample_every = 256`]; plus `2` dedicated
  frame-pointer `perf` runs using `release_fp`), zero source patches
  (`source_patch_sha256: null`).
- **Archive**: verified off-repo (`stage-attr-z3.tgz`, 1.7 MiB, SHA-256
  `1254253d35fa7982a43a5b729b7a5f5a7a4e6ece1fd66954a81eac0de63275a5`),
  `summary.json` `complete: true` (`92/92`), `remote-exit.json`
  `failed: false` (`92/92`), all 92 `{result.json, run-metadata.json}` pairs
  verified with `rc = 0`.
- **Sample quality**: **0 dropped probe samples** across all 78 single-stage
  probe runs (`8,229–8,517` pooled samples per stage per arm) and **0 lost
  `perf` samples** across both frame-pointer captures (`17K` samples each).
- **Scope**: single NVMe (`/dev/nvme1n1`, `ext4 rw,noatime`) on one Z3 host. No
  production parameter or algorithm changes.

## Executive Summary

1. **Single-stage monotonic probing removes the `6.23×–6.78×` nested-clock
   distortion seen in PR #940.**
   - `#[cfg(feature = "bench")]` itself still costs **`−7.78%` TPS on `B`**
     (`383.0k → 353.3k`) and **`−5.98%` TPS on `E`** (`375.3k → 352.9k`)
     between `release` and `bench_off`.
   - Adding any individual single-stage probe at `sample_every = 256` shifts
     throughput only by **`−0.85%` to `+0.89%`** vs `bench_off` on `B` and
     **`+0.23%` to `+2.74%`** on `E` (within run-to-run noise).
2. **`memtable_publish_total` (`4.53–4.71 µs`) and `frame_finish_total`
   (`3.97–4.30 µs`) together account for `~8.50–9.01 µs` of per-op monotonic
   wall time on Tokio workers — dominated by 3 concrete costs:**
   - **`frame_logical_encode`**: **`3,002.8 ns` (`75.6%`)** of
     `frame_finish_total` on `B`, **`3,221.5 ns` (`74.9%`)** on `E`.
     Matches `perf` showing `_blake3_compress_in_place_avx512` (`6.13%` `B` /
     `5.96%` `E`) and `crc32fast::baseline::update_fast_16` (`1.51%` /
     `1.63%`) on `tokio-rt-worker`.
   - **`memtable_skiplist_insert`**: **`2,298.1 ns` (`50.8%`)** of
     `memtable_publish_total` on `B`, **`2,366.2 ns` (`50.2%`)** on `E`.
     Matches `perf` showing `SkipList::search_position` (`5.06%` `B` /
     `5.21%` `E`) plus `libc.so.6` `0x19838d` (`3.33%` / `3.26%`, called from
     `SkipList::insert_internal` via `MemTable::publish_raw_batch`).
   - **`memtable_copy_bytes`**: **`1,041.2 ns` (`23.0%`)** of
     `memtable_publish_total` on `B`, **`1,128.8 ns` (`24.0%`)** on `E`.
     Matches `perf` showing `malloc` (`2.80%` `B` / `2.71%` `E`) driven by
     `bytes::bytes::Shared` (`box_new_uninit` inside
     `MemTable::publish_raw_batch`) and `AdmittedWalV8Batch` buffer allocation
     (`with_capacity::<u8>` inside `WalV8FrameJob::finish`).
3. **Frame-pointer `perf` exposes the remaining Tokio CPU outside encoding and
   MemTable insertion:**
   - **`InlineOrDetach` future polling**: **`5.60%` (`B`) / `5.13%` (`E`)**
     plus `put_async::{closure#0}` (**`2.33%` / `2.59%`**).
   - **Lock contention on Tokio workers**:
     - `parking_lot::raw_mutex::RawMutex::lock_slow`: **`5.04%` (`B`) /
       `3.97%` (`E`)**, with callers led by `PublicationState` inside
       `publish_commit_ts_async` (`0.94%` `B` / `0.87%` `E`) and
       `CoordinatorState` (`0.60%` on `B`).
     - `std::sys::sync::mutex::futex::Mutex::lock_contended`: **`1.60%` (`B`) /
       `1.62%` (`E`)**, spinning primarily on
       `tokio::util::linked_list::LinkedList<tokio::sync::notify::Waiter>`
       (`0.65%` `B` / `0.57%` `E`).
   - **Async wakeup/wait overhead**: `NotifiedProject::poll_notified`
     (`2.51%` / `2.33%`), `WalV8AsyncDurabilityWaiter::poll` (`1.78%` /
     `1.76%`), `publish_commit_ts_async` (`1.72%` / `1.62%`),
     `WalV8AsyncResourceCreditFuture::poll` (`1.36%` / `0.15%`), and
     `tokio::sync::batch_semaphore::Acquire::poll` (`1.17%` / `1.23%`).
4. **Arm `E` (`L=4, W=1024, P=6`) uses `60%` more `wal-io-worker` CPU
   than Arm `B` (`L=2, W=512, P=4`) without higher throughput:**
   - In `release`, `wal-io-worker` CPU rises from **`160.83%` (`B`) to
     `258.01%` (`E`)** (`+60.4%`) while TPS drops slightly
     (`383.0k → 375.3k`).
   - On `wal-io-worker` in `perf-comm-self.txt`,
     `sha2::sha256::x86::digest_blocks` jumps **`2.81×` (`0.37% → 1.04%`)**,
     `run_worker_loop` jumps **`1.63×` (`0.68% → 1.11%`)**, and
     `flush_durable_batch` jumps **`1.35×` (`0.77% → 1.04%`)**, alongside
     `SegQueue` (`0.36%`) and `WalV8DeferredPlacementQueue` (`0.30%`) appearing
     above the `0.3%` cutoff only on `E`.
   - Smaller batches could increase frontier and retirement work per put.
     Lane count, total window and preparation concurrency all changed together.
     Isolate each variable and measure tickets per group, records per page and
     fsyncs per operation before attributing the difference to batching.
5. **`mvcc_publish_commit_ts` wall time (spans `.await`, NOT pure CPU):**
   - Mean **`499.0 µs` (`p50 = 380.1 µs`, `p99 = 2,075.9 µs`)** on `B` and
     **`713.3 µs` (`p50 = 595.0 µs`, `p99 = 2,496.0 µs`)** on `E` (`+43.0%`
     mean). This captures end-to-end async publication waiting (ordered
     durability/publication queueing + Tokio scheduler wakeups), consistent
     with `E` having a larger total window (`W = 1024` vs `512`) and higher
     NVMe utilization (`95.8%` vs `82.5%`).

## Host, Build, Provenance & Caveats

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,668 KiB RAM) |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Single NVMe `/dev/nvme1n1` (`ext4 rw,noatime`, mdadm RAID0 stopped and reformatted prior to runs) |
| Source commit | `2d5d8e424cbffb4e5a982942eb0680df8dd9299d` (clean, no patch) |
| `release` binary | `--locked --release --no-default-features --bin write-perf` (`sha256: bac00d505e63...`, `54.47 s`) |
| `bench` binary | `--locked --release --features bench --bin write-perf` (`sha256: d28303864de9...`, `47.85 s`) |
| `release_fp` binary | `--locked --release --no-default-features --bin write-perf` with `RUSTFLAGS="-C force-frame-pointers=yes"` and `CARGO_PROFILE_RELEASE_DEBUG=line-tables-only` (`sha256: 695457f784e5...`, `48.21 s`) |
| `perf` tool | `perf version 7.0.14` (`sudo -n perf record -e cpu-clock:u -F 997 --call-graph fp`) |
| Default toolchain | `host-metadata.json` recorded `rustc 1.101.0` before Cargo auto-installed repo-pinned `nightly-2026-12-01` (`1.102.0-nightly`, `75a3786af 2026-11-30`) |
| Formal workload | `wal_async_point`, `--threads 1024`, `--tokio-threads 12`, `--value-size 1024`, `--pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --pitr-max-segment-bytes 1073741824 --target-sst-size 2147483648 --latency-sample-every 10 --timed-steady --warmup-secs 0 --measurement-secs 2` |
| Cloud lifecycle | Isolated VPC/subnet with `/32` SSH rule; destroyed cleanly via `terraform destroy` (`5 destroyed`) after local archive verification; all 6 `gcloud` resource checks (`instances`, `disks`, `addresses`, `firewall-rules`, `subnets`, `networks`) returned empty |

### Arms

| Arm | Lanes (`L`) | `W/Lane` | Total `W` | Global `P` | `v8_header_flags` | PITR Budget |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `B` | 2 | 256 | 512 | 4 | 3 | 10 GiB |
| `E` | 4 | 256 | 1024 | 6 | 3 | 20 GiB |

### Caveats & Execution Notes

1. **`perf_fp` measurement window adjustment (`5s → 3s`)**:
   `run_stage_attr_z3.py` completed all `90/90` formal runs cleanly, then
   `c1024_B_perf_fp` failed at `--measurement-secs 5` with
   `Error: timed_steady put_async exceeded 30s WAL rotation retry timeout`
   because 5s of Arm `B` writes exceeded M1's non-rotating 1 GiB/lane segment
   cap. Both `perf_fp` runs (`B` and `E`) were then completed via
   `finish_perf_and_aggregate.py` with `--measurement-secs 3` (`0.35s` delay,
   `2.2s` `perf record`), preserving the exact 1 GiB/lane segment size and
   budgets, and merged with the 90 completed formal runs (`92/92` complete).
2. **`mvcc_publish_commit_ts` measures async wall time, NOT CPU cost**: it
   starts before `publish_commit_ts_async().await` and finishes after it
   resolves, so it includes queueing for ordered publication and Tokio wakeup
   latency.
3. **Single-stage probes measure monotonic wall time (`Instant::now()`)**:
   unlike PR #940's nested `CLOCK_THREAD_CPUTIME_ID` timers, each stage is
   probed in its own process with a single monotonic timer pair. Independent
   cross-run timing noise plus per-pair `Instant::now()` overhead explains why
   the sum of the 5 `frame_job.finish()` child means slightly exceeds
   `frame_finish_total` (`−167.6 ns` on `B`, `−274.8 ns` on `E`).
4. **`perf` build overhead**: `release_fp` adds frame pointers and line tables
   plus active `perf record` sampling, reducing TPS by `−3.96%` (`B`) and
   `−6.96%` (`E`) relative to `release`. Treat `perf` percentages as
   directional CPU attribution, not exact release-binary timings.
5. **`perf report` call-graph artifact note**: on `perf 7.0.14`,
   `perf-process-children.txt` and `perf-caller-stacks.txt` produced identical
   byte output (`--children` did not switch away from self-overhead sorting with
   `-g graph,0.5,caller`). The committed extracts retain the concise top-symbol
   and caller-block views (`perf_c1024_{B,E}_{self_top,comm_top,callers_key}.txt`).
6. **`B` vs `E` is multi-variable**: `E` simultaneously changes `L` (`2 → 4`),
   total `W` (`512 → 1024`), and `P` (`4 → 6`). Differences between `B` and `E`
   reflect that combined configuration shift.

## 1. Baselines & Single-Stage Probe Perturbation

### Arm `B` (`L=2, W=256/lane, W_total=512, P=4`, 3 rounds per formal mode)

| Mode | TPS Mean | vs `bench_off` | P50 (ms) | P99 (ms) | P99.9 (ms) | CPU µs/op | WAL Worker % | Tokio Sum % | RSS (MiB) | Write MiB/s | Write IOPS | Avg QD | Util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `release` | 383,039.3 | - | 2.585 | 4.576 | 5.483 | 29.879 | 160.83% | 959.20% | 960.8 | 1,255.2 | 80,697.8 | 1.85 | 82.45% |
| `bench_off` | 353,254.7 | - | 2.840 | 4.867 | 5.704 | 32.796 | 167.31% | 968.13% | 891.6 | 1,135.0 | 64,500.5 | 1.50 | 78.95% |
| `frame_finish_total` | 355,952.8 | +0.76% | 2.821 | 4.822 | 5.758 | 32.561 | 166.51% | 971.02% | 897.7 | 1,138.3 | 63,700.9 | 1.49 | 78.48% |
| `frame_logical_encode` | 352,686.5 | -0.16% | 2.846 | 4.858 | 5.697 | 32.818 | 167.12% | 968.88% | 889.8 | 1,133.5 | 64,583.7 | 1.50 | 79.24% |
| `frame_encode_or_take_logical` | 350,261.8 | -0.85% | 2.866 | 4.867 | 5.887 | 33.048 | 166.92% | 968.32% | 884.1 | 1,126.5 | 64,241.6 | 1.49 | 80.49% |
| `frame_coordinator_publish` | 353,472.4 | +0.06% | 2.843 | 4.857 | 5.639 | 32.776 | 166.47% | 968.34% | 891.6 | 1,133.1 | 64,001.0 | 1.49 | 80.25% |
| `frame_ticket_resources` | 352,392.1 | -0.24% | 2.846 | 4.842 | 5.651 | 32.799 | 167.09% | 966.23% | 889.9 | 1,133.1 | 64,118.9 | 1.49 | 78.98% |
| `frame_io_publish` | 356,396.1 | +0.89% | 2.807 | 4.834 | 5.672 | 32.557 | 167.69% | 970.26% | 899.0 | 1,142.5 | 64,422.8 | 1.49 | 78.49% |
| `memtable_publish_total` | 356,294.6 | +0.86% | 2.821 | 4.830 | 5.684 | 32.524 | 168.14% | 970.42% | 898.5 | 1,141.6 | 64,109.9 | 1.49 | 78.97% |
| `memtable_decode_key` | 354,115.6 | +0.24% | 2.823 | 4.920 | 5.822 | 32.689 | 166.68% | 968.97% | 893.3 | 1,138.8 | 64,572.9 | 1.50 | 79.59% |
| `memtable_bloom` | 353,439.1 | +0.05% | 2.841 | 4.885 | 5.841 | 32.815 | 166.85% | 971.24% | 892.0 | 1,136.6 | 64,907.8 | 1.50 | 77.00% |
| `memtable_copy_bytes` | 352,628.4 | -0.18% | 2.851 | 4.927 | 5.854 | 32.769 | 167.30% | 965.63% | 890.4 | 1,133.0 | 64,183.5 | 1.48 | 78.81% |
| `memtable_skiplist_insert` | 355,327.5 | +0.59% | 2.816 | 4.878 | 5.888 | 32.691 | 166.66% | 971.73% | 896.4 | 1,140.9 | 64,620.9 | 1.50 | 78.48% |
| `memtable_accounting` | 355,023.7 | +0.50% | 2.822 | 4.843 | 5.650 | 32.650 | 167.09% | 970.99% | 896.1 | 1,140.0 | 64,544.3 | 1.50 | 79.98% |
| `mvcc_publish_commit_ts` | 355,568.8 | +0.66% | 2.820 | 4.877 | 5.928 | 32.468 | 165.82% | 965.66% | 897.0 | 1,137.3 | 63,496.1 | 1.48 | 79.24% |
| `perf_fp` (1 run, 3s) | 367,852.1 | +4.13% | 2.691 | 4.772 | 5.593 | 30.487 | 157.79% | 932.76% | 1,367.1 | 1,184.7 | 73,680.5 | 1.70 | 80.98% |

`bench_off` vs `release`: **`−7.78%`**. `perf_fp` vs `release`: **`−3.96%`**.

### Arm `E` (`L=4, W=256/lane, W_total=1024, P=6`, 3 rounds per formal mode)

| Mode | TPS Mean | vs `bench_off` | P50 (ms) | P99 (ms) | P99.9 (ms) | CPU µs/op | WAL Worker % | Tokio Sum % | RSS (MiB) | Write MiB/s | Write IOPS | Avg QD | Util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `release` | 375,322.8 | - | 2.640 | 4.733 | 5.574 | 31.912 | 258.01% | 900.75% | 944.4 | 1,568.8 | 156,735.5 | 3.47 | 95.77% |
| `bench_off` | 352,873.9 | - | 2.823 | 4.455 | 5.172 | 34.822 | 275.78% | 916.93% | 892.3 | 1,432.5 | 137,082.3 | 3.00 | 94.88% |
| `frame_finish_total` | 356,192.2 | +0.94% | 2.784 | 4.643 | 5.490 | 34.549 | 271.68% | 923.72% | 900.1 | 1,435.3 | 136,068.3 | 2.98 | 95.29% |
| `frame_logical_encode` | 362,559.6 | +2.74% | 2.738 | 4.605 | 5.487 | 33.990 | 272.82% | 924.47% | 916.2 | 1,448.8 | 135,587.8 | 2.98 | 95.24% |
| `frame_encode_or_take_logical` | 353,699.4 | +0.23% | 2.805 | 4.646 | 5.455 | 34.787 | 275.56% | 919.98% | 894.6 | 1,439.3 | 138,312.2 | 3.02 | 94.84% |
| `frame_coordinator_publish` | 358,843.3 | +1.69% | 2.763 | 4.509 | 5.242 | 34.365 | 277.65% | 920.26% | 907.1 | 1,453.5 | 138,885.1 | 3.04 | 95.58% |
| `frame_ticket_resources` | 359,861.4 | +1.98% | 2.756 | 4.510 | 5.381 | 34.142 | 272.33% | 920.70% | 910.2 | 1,442.5 | 135,375.2 | 2.97 | 95.06% |
| `frame_io_publish` | 357,245.4 | +1.24% | 2.770 | 4.607 | 5.491 | 34.441 | 273.23% | 921.12% | 903.2 | 1,439.2 | 136,400.8 | 2.98 | 94.88% |
| `memtable_publish_total` | 362,345.8 | +2.68% | 2.738 | 4.524 | 5.345 | 33.946 | 272.95% | 920.67% | 915.9 | 1,449.0 | 135,778.2 | 2.97 | 94.71% |
| `memtable_decode_key` | 358,550.0 | +1.61% | 2.761 | 4.557 | 5.326 | 34.353 | 272.88% | 922.33% | 906.8 | 1,441.5 | 135,621.2 | 2.97 | 95.08% |
| `memtable_bloom` | 357,661.4 | +1.36% | 2.770 | 4.585 | 5.372 | 34.467 | 275.81% | 921.37% | 904.6 | 1,447.5 | 138,291.5 | 3.02 | 95.46% |
| `memtable_copy_bytes` | 359,147.9 | +1.78% | 2.755 | 4.635 | 6.489 | 34.182 | 271.68% | 922.25% | 908.1 | 1,440.7 | 135,435.9 | 2.98 | 94.91% |
| `memtable_skiplist_insert` | 358,763.2 | +1.67% | 2.764 | 4.521 | 5.302 | 34.361 | 274.37% | 923.91% | 907.7 | 1,445.2 | 136,440.2 | 2.98 | 95.15% |
| `memtable_accounting` | 361,126.7 | +2.34% | 2.754 | 4.555 | 5.368 | 34.074 | 272.91% | 922.00% | 911.9 | 1,446.1 | 135,626.0 | 2.96 | 95.09% |
| `mvcc_publish_commit_ts` | 358,248.1 | +1.52% | 2.761 | 4.631 | 5.489 | 34.336 | 270.70% | 922.25% | 905.8 | 1,438.4 | 135,446.2 | 2.96 | 94.21% |
| `perf_fp` (1 run, 3s) | 349,181.8 | -1.05% | 2.838 | 5.106 | 5.934 | 33.486 | 248.58% | 870.41% | 1,302.5 | 1,419.8 | 137,582.6 | 3.10 | 94.92% |

`bench_off` vs `release`: **`−5.98%`**. `perf_fp` vs `release`: **`−6.96%`**.

## 2. `frame_job.finish()` Single-Stage Breakdown (ns)

| Arm | Stage | Samples | Mean | P50 | P90 | P99 | Min | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `B` | `frame_finish_total` | 8,363 | **3,972.8** | 3,549.0 | 5,036.0 | 10,490.3 | 2,229.0 | 43,041.0 |
| `B` | `frame_logical_encode` | 8,283 | **3,002.8** | 2,744.0 | 3,657.4 | 7,215.5 | 1,969.0 | 17,898.0 |
| `B` | `frame_encode_or_take_logical` | 8,229 | 107.7 | 107.0 | 129.0 | 148.0 | 47.0 | 6,382.0 |
| `B` | `frame_coordinator_publish` | 8,304 | 149.8 | 141.0 | 185.0 | 308.0 | 70.0 | 7,815.0 |
| `B` | `frame_ticket_resources` | 8,279 | 478.2 | 337.0 | 628.0 | 2,093.7 | 121.0 | 37,116.0 |
| `B` | `frame_io_publish` | 8,373 | 401.9 | 291.0 | 477.8 | 2,181.7 | 106.0 | 24,614.0 |
| `E` | `frame_finish_total` | 8,367 | **4,299.7** | 3,710.0 | 5,650.4 | 13,327.7 | 2,540.0 | 76,746.0 |
| `E` | `frame_logical_encode` | 8,517 | **3,221.5** | 2,842.0 | 3,844.4 | 9,796.5 | 1,957.0 | 118,207.0 |
| `E` | `frame_encode_or_take_logical` | 8,309 | 119.3 | 113.0 | 130.0 | 150.9 | 53.0 | 15,289.0 |
| `E` | `frame_coordinator_publish` | 8,429 | 164.5 | 152.0 | 190.0 | 305.0 | 70.0 | 7,910.0 |
| `E` | `frame_ticket_resources` | 8,451 | 493.9 | 328.0 | 620.0 | 2,104.0 | 126.0 | 42,631.0 |
| `E` | `frame_io_publish` | 8,391 | **575.2** | 318.0 | 1,119.0 | 4,392.4 | 155.0 | 62,743.0 |

- **Reconciliation**:
  - Arm `B`: `sum(5 children) = 4,140.4 ns` vs `frame_finish_total = 3,972.8 ns` (`diff = −167.6 ns` from independent-run noise and per-probe `Instant::now()` overhead). `frame_logical_encode` = **`75.6%`** of total.
  - Arm `E`: `sum(5 children) = 4,574.4 ns` vs `frame_finish_total = 4,299.7 ns` (`diff = −274.8 ns`). `frame_logical_encode` = **`74.9%`** of total.
  - Note `frame_io_publish` tail increases sharply on `E` (`mean 401.9 → 575.2 ns`, `p90 477.8 → 1,119.0 ns`, `p99 2,181.7 → 4,392.4 ns`).

## 3. MemTable Publish Single-Stage Breakdown (ns)

| Arm | Stage | Samples | Mean | P50 | P90 | P99 | Min | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `B` | `memtable_publish_total` | 8,375 | **4,525.4** | 4,217.0 | 5,845.6 | 11,162.7 | 1,982.0 | 20,861.0 |
| `B` | `memtable_decode_key` | 8,324 | 133.6 | 132.0 | 163.0 | 190.0 | 54.0 | 5,793.0 |
| `B` | `memtable_bloom` | 8,309 | 269.6 | 252.0 | 326.0 | 471.9 | 135.0 | 7,351.0 |
| `B` | `memtable_copy_bytes` | 8,289 | **1,041.2** | 745.0 | 1,660.0 | 6,111.5 | 265.0 | 13,657.0 |
| `B` | `memtable_skiplist_insert` | 8,354 | **2,298.1** | 2,179.0 | 3,076.7 | 5,854.6 | 496.0 | 25,058.0 |
| `B` | `memtable_accounting` | 8,345 | 144.9 | 140.0 | 170.0 | 208.0 | 62.0 | 7,875.0 |
| `E` | `memtable_publish_total` | 8,516 | **4,710.3** | 4,229.0 | 6,266.0 | 13,278.7 | 1,624.0 | 209,599.0 |
| `E` | `memtable_decode_key` | 8,428 | 134.6 | 130.0 | 165.0 | 194.0 | 54.0 | 9,647.0 |
| `E` | `memtable_bloom` | 8,405 | 280.6 | 259.0 | 335.0 | 475.0 | 136.0 | 11,158.0 |
| `E` | `memtable_copy_bytes` | 8,440 | **1,128.8** | 742.0 | 1,810.3 | 7,565.4 | 242.0 | 85,956.0 |
| `E` | `memtable_skiplist_insert` | 8,431 | **2,366.2** | 2,206.0 | 3,152.0 | 7,663.7 | 446.0 | 18,466.0 |
| `E` | `memtable_accounting` | 8,487 | 144.6 | 139.0 | 168.0 | 203.0 | 60.0 | 9,232.0 |

- **Reconciliation**:
  - Arm `B`: `sum(5 children) = 3,887.3 ns` vs `memtable_publish_total = 4,525.4 ns` (`+638.2 ns` residual across independent runs). `memtable_skiplist_insert` (`50.8%`) + `memtable_copy_bytes` (`23.0%`) = **`73.8%`**.
  - Arm `E`: `sum(5 children) = 4,054.8 ns` vs `memtable_publish_total = 4,710.3 ns` (`+655.6 ns` residual across independent runs). `memtable_skiplist_insert` (`50.2%`) + `memtable_copy_bytes` (`24.0%`) = **`74.2%`**.

The copy probe includes both calls to `shared_bytes_from_slice`, including
buffer allocation, byte copying and shared ownership setup. Child and parent
means come from separate runs. Their difference cannot identify a specific
unmeasured cost.

## 4. `mvcc_publish_commit_ts` Async Wall-Time Distribution (ns)

> **Warning**: spans `.await`; includes ordered-publication queueing and Tokio
> wakeup latency — **not** pure CPU execution time.

| Arm | Samples | Mean | P50 | P90 | P99 | Min | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `B` | 8,359 | 498,985.2 | 380,074.0 | 1,127,420.8 | 2,075,921.5 | 392.0 | 3,715,706.0 |
| `E` | 8,420 | 713,314.6 | 594,969.0 | 1,492,476.3 | 2,496,031.2 | 421.0 | 4,533,866.0 |

## 5. Frame-Pointer `perf` Attribution (`release_fp`, `997 Hz`, `0` Lost Samples)

- Arm `B`: `4,091,092 B` `perf.data`, `17K` samples (`~18.01B` event count).
- Arm `E`: `3,890,668 B` `perf.data`, `17K` samples (`~17.33B` event count).

### Top Self-Overhead Symbols

| Symbol | Comm | Arm `B` | Arm `E` | Primary Caller Attribution |
| --- | --- | ---: | ---: | --- |
| `_blake3_compress_in_place_avx512` | `tokio-rt-worker` | **6.13%** | **5.96%** | `AdmittedWalV8Batch::encode` via `WalV8FrameJob::finish` (`4.60%` `B` / `4.14%` `E`) |
| `InlineOrDetach<KvEngine::put_async>` | `tokio-rt-worker` | **5.60%** | **5.13%** | Future state machine polling across `put_async` |
| `SkipList::search_position` | `tokio-rt-worker` | **5.06%** | **5.21%** | `SkipMap::insert` inside `MemTable::publish_raw_batch` |
| `parking_lot::RawMutex::lock_slow` | `tokio-rt-worker` | **5.04%** | **3.97%** | `PublicationState` (`0.94%` `B` / `0.87%` `E`) in `publish_commit_ts_async`; `CoordinatorState` (`0.60%` `B`) |
| `libc.so.6` `0x19838d` | `tokio-rt-worker` | **3.33%** | **3.26%** | `SkipList::insert_internal` inside `MemTable::publish_raw_batch` |
| `malloc` | `tokio-rt-worker` | **2.80%** | **2.71%** | `bytes::bytes::Shared` (`box_new_uninit`, `0.79%` `B`) in `publish_raw_batch`; `with_capacity::<u8>` (`0.61%` `B` / `0.56%` `E`) in `AdmittedWalV8Batch::encode` |
| `NotifiedProject::poll_notified` | `tokio-rt-worker` | **2.51%** | **2.33%** | Tokio `Notify` waiter polling |
| `KvEngine::put_async::{closure#0}` | `tokio-rt-worker` | **2.33%** | **2.59%** | Outer async write wrapper |
| `WalV8AsyncDurabilityWaiter::poll` | `tokio-rt-worker` | **1.78%** | **1.76%** | Async durability waiting |
| `publish_commit_ts_async::{closure#0}` | `tokio-rt-worker` | **1.72%** | **1.62%** | Ordered MVCC publication lock (`0.54%` `E`) |
| `std::sys::sync::mutex::futex::Mutex::lock_contended` | `tokio-rt-worker` | **1.60%** | **1.62%** | Spinning (`1.04%` both) on `tokio::sync::notify::Waiter` linked list (`0.65%` `B` / `0.57%` `E`) |
| `crc32fast::baseline::update_fast_16` | `tokio-rt-worker` | **1.51%** | **1.63%** | Scalar fallback path for CRC32 updates |
| `WalV8AsyncResourceCreditFuture::poll` | `tokio-rt-worker` | 1.36% | 0.15% | Credit acquisition waiter |
| `WalV8FrameJob::finish` | `tokio-rt-worker` | 1.19% | 1.26% | Frame finish wrapper |
| `batch_semaphore::Acquire::poll` | `tokio-rt-worker` | 1.17% | 1.23% | Preparation permit semaphore (`P=4`/`P=6`) |
| `MemTable::publish_raw_batch` TLS `Vec` | `tokio-rt-worker` | 1.05% | 0.89% | Scratch buffer TLS access in `publish_raw_batch` |

### `wal-io-worker` Self-Overhead Comparison (`perf-comm-self.txt`, ≥0.3%)

| Symbol (`wal-io-worker`) | Arm `B` (`L=2`) | Arm `E` (`L=4`) | Ratio (`E / B`) |
| --- | ---: | ---: | ---: |
| `parallel_worker::run_worker_loop` | 0.68% | **1.11%** | **1.63×** |
| `admission::flush_durable_batch` | 0.77% | **1.04%** | **1.35×** |
| `sha2::sha256::x86::digest_blocks` | 0.37% | **1.04%** | **2.81×** |
| `_blake3_compress_in_place_avx512` | 0.60% | 0.62% | 1.03× |
| `crc32fast::baseline::update_fast_16` | 0.38% | 0.46% | 1.21× |
| `cfree` | <0.30% | 0.42% | - |
| `crc32fast::specialized::pclmulqdq::calculate` | 0.32% | 0.42% | 1.31× |
| `retire_durable_batch_with_data_...` | 0.35% | 0.41% | 1.17× |
| `WalV8WorkerDurabilityHandler` trait / `finish_publish` | 0.30% | 0.76% | 2.53× |
| `SegQueue<DeferredDataTicket>` | <0.30% | 0.36% | - |
| `WalV8DeferredPlacementQueue` | <0.30% | 0.30% | - |

*Sum of `≥0.3%` entries in `perf-comm-self.txt`: `tokio-rt-worker` `65.84%` (`B`) / `63.30%` (`E`); `wal-io-worker` `3.77%` (`B`) / `6.94%` (`E`).*

## 6. Evidence-Backed Optimization Targets

These priorities draw on independent bench and frame-pointer perf runs.
The bench probes use `Instant` and include waiting and preemption. Their
elapsed times cannot establish a share of producer CPU.

1. **MemTable publish (`4.53–4.71 µs` elapsed)**:
   - SkipList insertion took `2.30–2.37 µs`. Separately, perf attributed
     `5.1–5.2%` of samples to `SkipList::search_position`.
   - Allocation and copying together took `1.04–1.13 µs`. Perf also found allocation in `bytes::Shared`.
     An arena may reduce allocations. Avoiding the copy requires transferring
     ownership or sharing immutable storage through publication.
2. **WAL frame encoding (`3.00–3.22 µs`, ~75% of `frame_job.finish()`)**:
   - `_blake3_compress_in_place_avx512` (`6.0–6.1%`), `crc32fast::baseline`
     (`1.5–1.6%` — check why the scalar baseline path runs instead of
     `pclmulqdq`), and `AdmittedWalV8Batch::encode` buffer allocation
     (`with_capacity::<u8>`, `~0.6%` `malloc`).
3. **Async notification & `PublicationState` lock contention**:
   - `RawMutex::lock_slow` (`4.0–5.0%`, led by `PublicationState` `0.87–0.94%`
     and `CoordinatorState` `0.60%`) plus `std::sync::Mutex::lock_contended` on
     `tokio::sync::notify::Waiter` linked list (`1.6%` total). Batching or
     coalescing publication wakeups directly attacks both lock-spin costs and
     `NotifiedProject::poll_notified` (`2.3–2.5%`).
4. **Keep arm B as the baseline**. Arm E had lower throughput and higher
   device write traffic. The executive summary outlines
   the controls needed to test the batching hypothesis.

## Files in This Directory

- `README.md` — this report.
- `runs.csv` — per-run metrics for all 92 runs.
- `stage_summary.json` — pooled per-mode/per-stage summary statistics.
- `summary.json`, `host-metadata.json`, `builds.json`, `plan.json` — run
  provenance and parameters.
- `perf_c1024_{B,E}_self_top.txt` — top 80 self-overhead symbol lines from
  `perf-process-self.txt`.
- `perf_c1024_{B,E}_comm_top.txt` — top 120 `(comm, symbol)` lines from
  `perf-comm-self.txt`.
- `perf_c1024_{B,E}_callers_key.txt` — caller-stack blocks for the key hot
  symbols cited above.
- `run_stage_attr_z3.py` — verbatim 92-run runner script.
- `finish_perf_and_aggregate.py` — verbatim script used to rerun the 2
  `perf_fp` runs at 3s and aggregate all 92 runs.

## Replaying the archived scripts

Use a disposable host and a fresh copy of the formal results. The finishing
script imports `~/run_stage_attr_z3.py`. Install the adjacent runner there
and verify byte equality before execution. The script deletes existing perf
run directories. Remove `summary.json` and `remote-exit.json` from the working
copy before starting so an interrupted attempt cannot inherit success.
Verify all 92 result and metadata pairs against the plan, the two new perf
captures and both completion files before accepting the replay.
