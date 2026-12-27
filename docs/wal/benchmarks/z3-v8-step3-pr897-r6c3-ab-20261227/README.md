# Z3 Single-SSD R6c-3 Pre-Stage Incoming Top-Up A/B Report (PR #897)

- **Arm A (Baseline)**: `960b2e8eab384755bce1c1694eed6e4e993b8fbd` (merged PR #896 / R6c-2 report on `main`)
- **Arm B (Candidate)**: `c167f6e2cac0ccab7191425b7ff6de96ecb01f6f` (PR #897, **unmerged** at report time)
- **Host**: GCP `z3-highmem-16-highlssd`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs pinned to `[0..15]`, kernel `7.0.0-1022-gcp`
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4 rw,noatime`; RAID0 stopped and reformatted; non-RAID verified by runner)
- **WAL config**: `v8_header_flags = 1` (`PACKED_DATA`), `wal_io_mode = parallel`, `pitr = true`, `compaction = none`, `memtable_limit = 8`
- **Completeness**: `36/36` runs completed (`rc = 0`, `effective_cpus = [0..15]`, `6/6` diag `wal_io_stable = true`, `clock_errors = 0`, exact 21-stage CPU summation, `0` CSV mismatches)
- **Retained Archive SHA-256**: `8414551f3a188670cd8ef79bd99d18d588c82e65554c4fa968f2b42fd97c2b92` (`step3-r6c3-ab-v2-z3-results.tar.gz`, 135 KiB, kept off-repo)

## Executive Summary & Verdict

R6c-3 adds a strictly bounded, zero-sleep, single-pass pre-stage `incoming` top-up inside V8 deferred placement (with `pass1_busy` guard, strict `pack_count >= 2 && !another_same_size_fits` full-page emission, and summed-ticket 128-ticket budget accounting).

**Close #897 without merging.** Neither C512 T12 workload showed a reliable Release throughput gain. Keep the existing single pass and archive the candidate branch.

- **`c512_1k_t12` (1 KiB)**: Top-up worked mechanically — `43,608` attempts placed `38,945` exact 3-ticket pages (`116,835` tickets, **0.893 frames/attempt**), raising `frames/SQE` **`3.058 → 3.452` (`+12.86%`)**, cutting `DATA SQE / 1k` **`114.20 → 100.71` (`−11.81%`)**, cutting `fsync` **`12,032 → 11,464` (`−4.72%`)**, and lifting solo-inclusive `tickets/group` **`39.221 → 41.578` (`+6.01%`)**. However, **Release TPS stayed flat (`268,425.1 → 267,672.0`, `−0.28%`, 1/3 wins; `w_ns/op` `+1.21%`, 0/3)**. In the separate diagnostic run, sampled wall time rose from 41.26 to 48.44 µs per loop (+17.41%). The CPU shares of placement and incoming reorder increased by 2.561 and 0.727 percentage points. Extra placement work may have offset submission savings. A single instrumented run per arm cannot establish the cause of the Release result.
- **`c512_256b_t12` (256 B)**: `61,922` top-up attempts produced only **`348` exact 11-ticket pages (`3,828` tickets, 0.0056 frames/attempt)**, with higher sampled CPU shares (`placement` `+1.550pp` / `+13.20%` rel., `incoming_reorder` `+0.975pp` / `+41.96%` rel., sampled `loop_wall_us/iter` **`34.19 → 36.65 µs`, `+7.20%`**). **Page density did not regress** (`packed_tickets / packed_frame`: `6.010 → 6.233`, `+3.72%`, Diag `bytes/op` `−2.66%`). Release showed high 2 s run-to-run variance (`−1.89%`, 1/3 here vs `+3.33%`, 3/3 in the preliminary pre-fix run on `a100f81e` — see Appendix).
- **C512 1 KiB T8 and C16** gained 0.82% and 0.53% throughput respectively. T8 P99.9 rose 3.84% (worse in all three pairs) and mean run maximum rose 10.97%. C16 worker ns/op rose 0.54%.
- **`pitr_c512_1k_512m_t8` (10 s rotation)**: Flat TPS (`226,450.3 → 226,338.3`, `−0.05%`, 2/3), `P99.9` `39.33 → 38.93 ms` (`−1.02%`, 2/3), `Max` `55.42 → 59.99 ms` (`+8.24%`, 0/3).

## Suite 1: Release A/B Summary (`--no-default-features`, 3 interleaved pairs)

Pure WAL runs use `warmup_secs = 0, measurement_secs = 2`; PITR runs use `warmup_secs = 2, measurement_secs = 10` with `TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link`, `512 MiB` segments/SSTs.

| Cell | TPS A → B (`Δ`, wins) | P50 ms A → B (`Δ`, wins) | P99 ms A → B (`Δ`, wins) | P99.9 ms A → B (`Δ`, wins) | Max ms A → B (`Δ`, wins) | CPU µs/op A → B (`Δ`, wins) | `w_ns/op` A → B (`Δ`, wins) | `bytes/op` A → B (`Δ`, wins) | Peak RSS MiB A → B (`Δ`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c512_1k_t12` | `268,425.07 → 267,672.03` (`−0.28%`, 1/3) | `1.76 → 1.77` (`+0.93%`, 0/3) | `4.17 → 4.14` (`−0.69%`, 1/3) | `5.37 → 5.42` (`+0.78%`, 1/3) | `8.12 → 8.23` (`+1.38%`, 1/3) | `41.26 → 41.63` (`+0.89%`, 0/3) | `3,364.75 → 3,405.50` (`+1.21%`, 0/3) | `3,171.68 → 3,168.19` (`−0.11%`, 2/3) | `715.97 → 715.51` (`−0.06%`) |
| `c512_256b_t12` | `302,499.50 → 296,775.40` (`−1.89%`, 1/3) | `1.58 → 1.61` (`+1.88%`, 1/3) | `3.54 → 3.63` (`+2.54%`, 1/3) | `4.72 → 4.80` (`+1.68%`, 2/3) | `7.21 → 6.88` (`−4.55%`, 1/3) | `36.65 → 37.26` (`+1.65%`, 1/3) | `3,061.29 → 3,119.53` (`+1.90%`, 1/3) | `1,616.70 → 1,665.51` (`+3.02%`, 1/3) | `486.61 → 494.02` (`+1.52%`) |
| `c512_1k_t8` | `241,775.63 → 243,748.47` (`+0.82%`, 2/3) | `1.98 → 1.96` (`−1.09%`, 3/3) | `4.48 → 4.51` (`+0.66%`, 1/3) | `5.47 → 5.68` (`+3.84%`, 0/3) | `7.31 → 8.11` (`+10.97%`, 1/3) | `36.89 → 36.60` (`−0.79%`, 3/3) | `3,684.74 → 3,620.85` (`−1.73%`, 3/3) | `3,352.87 → 3,332.61` (`−0.60%`, 3/3) | `650.50 → 655.70` (`+0.80%`) |
| `c16_1k` | `71,179.83 → 71,560.30` (`+0.53%`, 3/3) | `0.20 → 0.20` (`−0.38%`, 3/3) | `0.50 → 0.49` (`−1.16%`, 2/3) | `0.88 → 0.67` (`−23.77%`, 2/3) | `1.39 → 1.23` (`−11.53%`, 1/3) | `43.91 → 43.66` (`−0.55%`, 3/3) | `8,289.67 → 8,334.27` (`+0.54%`, 1/3) | `5,556.00 → 5,530.14` (`−0.47%`, 3/3) | `205.87 → 207.06` (`+0.58%`) |
| `pitr_c512_1k_512m_t8` | `226,450.30 → 226,338.30` (`−0.05%`, 2/3) | `1.99 → 1.99` (`+0.27%`, 1/3) | `5.48 → 5.48` (`+0.04%`, 1/3) | `39.33 → 38.93` (`−1.02%`, 2/3) | `55.42 → 59.99` (`+8.24%`, 0/3) | `41.59 → 41.68` (`+0.24%`, 1/3) | N/A | N/A | `1,397.01 → 1,385.97` (`−0.79%`) |

*PITR `bytes_per_op` is omitted because device writes include the 2 s warmup window while `ops` covers only the 10 s measurement window; PITR `worker_cpu_ns_per_op` is omitted because WAL segment rotation replaces `wal-io-worker` threads (`cpu_sample_incomplete = true`).*

### Per-Rep Release Data (`runs.csv` verbatim)

| `run_id` | Arm | TPS | P50 ms | P99 ms | P99.9 ms | Max ms | CPU µs/op | `w_ns/op` | `bytes/op` | Peak RSS MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `rel_c512_1k_t12_a_r1` | `A` | `265106.7` | `1.785369` | `4.136364` | `5.214591` | `8.374487` | `41.882` | `3429.56` | `3184.34` | `707.61` |
| `rel_c512_1k_t12_b_r1` | `B` | `262689.4` | `1.80367` | `4.23893` | `5.550327` | `10.195037` | `42.169` | `3460.74` | `3186.69` | `704.7` |
| `rel_c512_256b_t12_a_r1` | `A` | `305288.6` | `1.56938` | `3.427971` | `4.631828` | `8.625258` | `36.399` | `3020.09` | `1587.64` | `487.51` |
| `rel_c512_256b_t12_b_r1` | `B` | `295881.1` | `1.62028` | `3.548511` | `4.621095` | `5.986993` | `37.462` | `3115.1` | `1650.31` | `503.9` |
| `rel_c512_1k_t8_a_r1` | `A` | `241647.0` | `1.972887` | `4.525006` | `5.565372` | `8.205544` | `36.753` | `3686.37` | `3345.24` | `649.65` |
| `rel_c512_1k_t8_b_r1` | `B` | `246486.1` | `1.930436` | `4.580555` | `5.792642` | `7.959162` | `36.28` | `3588.44` | `3334.05` | `662.79` |
| `rel_c16_1k_a_r1` | `A` | `71220.6` | `0.201142` | `0.508115` | `0.723274` | `0.93366` | `43.896` | `8226.55` | `5570.23` | `205.94` |
| `rel_c16_1k_b_r1` | `B` | `71911.3` | `0.199447` | `0.495797` | `0.662902` | `1.04778` | `43.569` | `8322.75` | `5521.79` | `207.77` |
| `rel_pitr_c512_1k_512m_t8_a_r1` | `A` | `225822.4` | `1.983085` | `5.591168` | `39.33603` | `56.601482` | `41.551` | `` | `` | `1387.28` |
| `rel_pitr_c512_1k_512m_t8_b_r1` | `B` | `226007.0` | `1.99646` | `5.521303` | `38.736612` | `60.378218` | `41.802` | `` | `` | `1414.13` |
| `rel_c512_1k_t12_b_r2` | `B` | `273508.4` | `1.720238` | `4.153837` | `5.587633` | `7.98276` | `41.019` | `3324.58` | `3149.93` | `728.4` |
| `rel_c512_1k_t12_a_r2` | `A` | `272885.5` | `1.719494` | `4.13086` | `5.305262` | `7.59919` | `40.603` | `3309.08` | `3152.46` | `728.77` |
| `rel_c512_256b_t12_b_r2` | `B` | `305194.4` | `1.554208` | `3.591579` | `4.708756` | `6.846032` | `36.448` | `3039.7` | `1626.66` | `472.23` |
| `rel_c512_256b_t12_a_r2` | `A` | `298434.8` | `1.603539` | `3.620759` | `4.844929` | `6.423304` | `37.182` | `3109.56` | `1655.88` | `486.71` |
| `rel_c512_1k_t8_b_r2` | `B` | `241915.6` | `1.967558` | `4.544004` | `5.714679` | `8.253793` | `36.726` | `3630.61` | `3344.67` | `650.65` |
| `rel_c512_1k_t8_a_r2` | `A` | `242968.3` | `1.974964` | `4.493938` | `5.475153` | `6.938871` | `36.742` | `3666.32` | `3351.28` | `654.42` |
| `rel_c16_1k_b_r2` | `B` | `70978.1` | `0.199712` | `0.495673` | `0.656201` | `1.806286` | `43.77` | `8344.82` | `5528.81` | `205.72` |
| `rel_c16_1k_a_r2` | `A` | `70826.1` | `0.200033` | `0.489482` | `1.26054` | `2.464641` | `43.884` | `8273.79` | `5551.09` | `204.9` |
| `rel_pitr_c512_1k_512m_t8_b_r2` | `B` | `226824.4` | `1.990068` | `5.411078` | `38.673816` | `63.806744` | `41.578` | `` | `` | `1362.87` |
| `rel_pitr_c512_1k_512m_t8_a_r2` | `A` | `226569.4` | `1.997275` | `5.348642` | `39.941271` | `54.195964` | `41.718` | `` | `` | `1420.32` |
| `rel_c512_1k_t12_a_r3` | `A` | `267283.0` | `1.762101` | `4.228397` | `5.604187` | `8.376839` | `41.309` | `3355.62` | `3178.24` | `711.52` |
| `rel_c512_1k_t12_b_r3` | `B` | `266818.3` | `1.792265` | `4.016118` | `5.112177` | `6.507776` | `41.704` | `3431.17` | `3167.94` | `713.43` |
| `rel_c512_256b_t12_a_r3` | `A` | `303775.1` | `1.570894` | `3.565748` | `4.688826` | `6.581995` | `36.373` | `3054.23` | `1606.59` | `485.61` |
| `rel_c512_256b_t12_b_r3` | `B` | `289250.7` | `1.658524` | `3.744459` | `5.07388` | `7.813929` | `37.856` | `3203.8` | `1719.55` | `505.94` |
| `rel_c512_1k_t8_a_r3` | `A` | `240711.6` | `2.002466` | `4.435391` | `5.3717` | `6.780333` | `37.171` | `3701.52` | `3362.08` | `647.44` |
| `rel_c512_1k_t8_b_r3` | `B` | `242843.7` | `1.987607` | `4.418732` | `5.535516` | `8.116557` | `36.789` | `3643.5` | `3319.11` | `653.66` |
| `rel_c16_1k_a_r3` | `A` | `71492.8` | `0.198113` | `0.4953` | `0.647467` | `0.784497` | `43.941` | `8368.68` | `5546.68` | `206.78` |
| `rel_c16_1k_b_r3` | `B` | `71791.5` | `0.197834` | `0.48413` | `0.686706` | `0.846262` | `43.655` | `8335.24` | `5539.81` | `207.69` |
| `rel_pitr_c512_1k_512m_t8_a_r3` | `A` | `226959.1` | `1.986746` | `5.486804` | `38.713036` | `55.463846` | `41.489` | `` | `` | `1383.44` |
| `rel_pitr_c512_1k_512m_t8_b_r3` | `B` | `226183.5` | `1.996727` | `5.500735` | `39.377209` | `55.77883` | `41.673` | `` | `` | `1380.9` |

## Suite 2: Bench Diagnostics (`--features bench --profile --mutex-lock-sample-every 64`, `TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY=64`)

Diagnostic cells are `n = 1` per arm; do not use bench-instrumented TPS as Release performance claims. All `6/6` runs passed `wal_io_stable = true`, `clock_errors = 0`, and exact 21-stage CPU summation (raw deltas retained in `diag_counters.json`).

Divide sampled wall time, CPU time and placed tickets by the recorded `worker_cpu.work.sampled_loops` in [diag_counters.json](diag_counters.json). The sampling interval of 64 does not determine the exact count. The archived CSV retains the original sampled totals divided by all loop iterations.

Frames per attempt measures output. One attempt can place multiple frames. The fraction of productive attempts at 256 B is at most 348 / 61,922 (about 0.562%). Exact success counts were not collected.

| Metric | `c512_1k_t12` A → B (`Δ`) | `c512_256b_t12` A → B (`Δ`) | `c16_1k` A → B (`Δ`) |
|---|---:|---:|---:|
| Diag TPS | `235,395.4 → 237,744.6` (`+1.00%`) | `258,363.2 → 256,093.5` (`−0.88%`) | `65,429.0 → 66,078.0` (`+0.99%`) |
| `worker_cpu_ns_per_op` | `4,046.81 → 3,982.43` (`−1.59%`) | `3,688.61 → 3,721.30` (`+0.89%`) | `9,909.98 → 9,812.64` (`−0.98%`) |
| `data_sqes_submitted` | `53,793 → 47,904` (`−10.95%`) | `73,898 → 69,787` (`−5.56%`) | `56,779 → 55,313` (`−2.58%`) |
| `packed_data_frames` | `163,190 → 163,852` (`+0.41%`) | `86,045 → 82,119` (`−4.56%`) | `44,793 → 45,022` (`+0.51%`) |
| `packed_tickets` | `470,583 → 475,163` (`+0.97%`) | `517,112 → 511,878` (`−1.01%`) | `111,385 → 112,705` (`+1.19%`) |
| `solo_deferred_data_frames` | `1,323 → 1,492` (`+12.77%`) | `792 → 1,075` (`+35.73%`) | `19,575 → 19,524` (`−0.26%`) |
| `fsync_sqe_count` | `12,032 → 11,464` (`−4.72%`) | `14,338 → 14,335` (`−0.02%`) | `19,177 → 19,306` (`+0.67%`) |
| `frames_per_sqe` | **`3.058 → 3.452` (`+12.86%`)** | `1.175 → 1.192` (`+1.45%`) | `1.134 → 1.167` (`+2.93%`) |
| `packed_tickets_per_packed_frame` | `2.884 → 2.900` (`+0.57%`) | **`6.010 → 6.233` (`+3.72%`)** | `2.487 → 2.503` (`+0.67%`) |
| `tickets_per_group` (solo-incl.) | `39.221 → 41.578` (`+6.01%`) | `36.121 → 35.783` (`−0.94%`) | `6.829 → 6.849` (`+0.29%`) |
| `data_sqes_per_1k_ops` | **`114.20 → 100.71` (`−11.81%`)** | `142.94 → 136.24` (`−4.69%`) | `433.63 → 418.37` (`−3.52%`) |
| `fsync_per_1k_ops` | `25.54 → 24.10` (`−5.64%`) | `27.73 → 27.98` (`+0.90%`) | `146.46 → 146.03` (`−0.29%`) |
| `frames_per_1k_ops` | `349.27 → 347.60` (`−0.48%`) | `167.97 → 162.41` (`−3.31%`) | `491.58 → 488.21` (`−0.69%`) |
| `bytes_per_op` (Diag) | `3,177.56 → 3,148.59` (`−0.91%`) | `1,668.58 → 1,624.26` (`−2.66%`) | `5,474.54 → 5,442.25` (`−0.59%`) |
| `top_up_attempts` | `43,608` | `61,922` | `17,494` |
| `top_up_placed_frames` / `tickets` | `38,945` / `116,835` (`3.000`/f, 0.893 frames/attempt) | `348` / `3,828` (`11.000`/f, 0.0056 frames/attempt) | `2,317` / `6,951` (`3.000`/f, 0.1324 frames/attempt) |
| `loop_iterations` | `81,422 → 74,085` (`−9.01%`) | `109,671 → 103,148` (`−5.95%`) | `154,147 → 153,349` (`−0.52%`) |
| Sampled loops | 1,313 → 1,168 | 1,730 → 1,632 | 2,430 → 2,424 |
| Wall µs / sampled loop | `41.26 → 48.44` (+17.41%) | `34.19 → 36.65` (+7.20%) | `20.97 → 20.84` (−0.64%) |
| CPU µs / sampled loop | `39.30 → 46.35` (+17.96%) | `32.75 → 35.24` (+7.59%) | `17.20 → 17.23` (+0.18%) |
| Placed tickets / sampled loop | `6.07 → 7.83` (+28.93%) | `5.50 → 5.65` (+2.77%) | `1.00 → 1.05` (+5.42%) |
| `allocator_busy_retries` | `1,106 → 1,089` (`−1.54%`) | `2,686 → 965` (`−64.07%`) | `273 → 214` (`−21.61%`) |
| `hol_blocked_polls` | `872 → 1,322` (`+51.61%`) | `1,243 → 1,891` (`+52.13%`) | `165 → 298` (`+80.61%`) |
| `inflight_incoming_mean` | `4.094 → 1.729` (`−57.77%`) | `2.512 → 0.647` (`−74.24%`) | `0.611 → 0.155` (`−74.63%`) |
| `inflight_head_buffered_pct` | `26.56% → 67.68%` | `2.52% → 87.95%` | `4.05% → 29.22%` |
| `inflight_tail_held_pct` | `26.56% → 14.58%` | `2.52% → 22.39%` | `4.05% → 13.09%` |

## Complete 21-Stage Worker CPU Breakdown (`diag_counters.json`)

| Stage | `1K` A | `1K` B | `1K Δ` | `256B` A | `256B` B | `256B Δ` | `C16` A | `C16` B | `C16 Δ` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `command_drain` | `2.553%` | `2.299%` | `-0.255pp` | `2.967%` | `2.659%` | `-0.308pp` | `3.066%` | `3.017%` | `-0.048pp` |
| `incoming_reorder` | `2.117%` | `2.844%` | `+0.727pp` | `2.321%` | `3.295%` | `+0.975pp` | `1.583%` | `2.037%` | `+0.455pp` |
| `placement` | `12.968%` | `15.530%` | `+2.561pp` | `11.744%` | `13.294%` | `+1.550pp` | `7.219%` | `8.194%` | `+0.976pp` |
| `encode` | `6.873%` | `7.394%` | `+0.521pp` | `3.308%` | `3.094%` | `-0.214pp` | `2.428%` | `2.466%` | `+0.038pp` |
| `stamp` | `0.035%` | `0.029%` | `-0.006pp` | `0.012%` | `0.012%` | `-0.000pp` | `0.620%` | `0.643%` | `+0.024pp` |
| `extent` | `2.854%` | `3.201%` | `+0.346pp` | `2.627%` | `2.340%` | `-0.287pp` | `2.518%` | `2.556%` | `+0.038pp` |
| `group_build` | `1.241%` | `1.026%` | `-0.214pp` | `1.392%` | `1.175%` | `-0.217pp` | `1.361%` | `1.267%` | `-0.094pp` |
| `group_enqueue` | `1.191%` | `1.026%` | `-0.165pp` | `1.248%` | `1.135%` | `-0.112pp` | `1.191%` | `1.146%` | `-0.045pp` |
| `sqe_stage` | `2.295%` | `2.024%` | `-0.271pp` | `2.492%` | `2.250%` | `-0.242pp` | `3.354%` | `3.296%` | `-0.058pp` |
| `ring_submit` | `10.278%` | `9.334%` | `-0.944pp` | `10.444%` | `9.670%` | `-0.774pp` | `10.699%` | `10.609%` | `-0.090pp` |
| `cq_reap` | `1.261%` | `1.079%` | `-0.182pp` | `1.513%` | `1.423%` | `-0.091pp` | `2.535%` | `2.482%` | `-0.053pp` |
| `completion` | `7.613%` | `6.956%` | `-0.657pp` | `7.003%` | `6.827%` | `-0.176pp` | `7.015%` | `6.720%` | `-0.295pp` |
| `digest` | `4.980%` | `5.135%` | `+0.155pp` | `5.201%` | `5.119%` | `-0.081pp` | `2.468%` | `2.401%` | `-0.068pp` |
| `durability` | `9.019%` | `8.665%` | `-0.354pp` | `10.147%` | `10.123%` | `-0.024pp` | `12.895%` | `12.486%` | `-0.410pp` |
| `retirement` | `10.199%` | `10.863%` | `+0.664pp` | `10.932%` | `11.449%` | `+0.517pp` | `3.919%` | `3.487%` | `-0.432pp` |
| `buffer_recycle` | `2.922%` | `2.739%` | `-0.183pp` | `1.588%` | `1.719%` | `+0.131pp` | `1.362%` | `1.407%` | `+0.046pp` |
| `wakeup` | `5.928%` | `6.079%` | `+0.151pp` | `6.453%` | `6.432%` | `-0.021pp` | `3.689%` | `3.380%` | `-0.309pp` |
| `poll` | `0.530%` | `0.426%` | `-0.104pp` | `0.666%` | `0.550%` | `-0.116pp` | `6.565%` | `6.716%` | `+0.151pp` |
| `deferred_poll_glue` | `4.570%` | `4.450%` | `-0.120pp` | `5.366%` | `5.827%` | `+0.461pp` | `5.333%` | `5.642%` | `+0.309pp` |
| `loop_glue` | `8.051%` | `6.760%` | `-1.291pp` | `9.585%` | `8.822%` | `-0.764pp` | `15.094%` | `15.095%` | `+0.001pp` |
| `other` | `2.520%` | `2.139%` | `-0.381pp` | `2.992%` | `2.787%` | `-0.205pp` | `5.087%` | `4.951%` | `-0.135pp` |
| **Total** | **`100.000%`** | **`100.000%`** | — | **`100.000%`** | **`100.000%`** | — | **`100.000%`** | **`100.000%`** | — |

Sampled total CPU (`cpu_ns` over 1/64 iterations): `c512_1k_t12` A=`51,595,375` / B=`54,140,524`; `c512_256b_t12` A=`56,666,019` / B=`57,512,833`; `c16_1k` A=`41,792,797` / B=`41,765,642`.

## Caveats & Open Items

- The unmerged candidate also has a mixed-size boundary case at `placement.rs:622`. The fill check uses the last record size, which can exceed the smallest legal next record.
- 2 s pure-WAL runs exhibit noticeable variance on `c512_256b_t12` (Arm A averaged `302.5k` here vs `292.3k` in the preliminary pre-fix run). Longer measurement windows (e.g., 5–10 s) would narrow confidence intervals if re-testing.
- **Appendix — Preliminary pre-fix v1 run (`960b2e8e` vs `a100f81e`, not included in `runs.csv`)**: Before the 3 review fixes in `c167f6e2`, an initial 36-run Z3 A/B (SHA-256 `d2e928320e051ac04cad3d0c61b2a8059a820c2ac903f169620f4f599b32c067`) recorded Release TPS deltas of `c512_1k_t12` `−0.81%` (1/3), `c512_256b_t12` `+3.33%` (3/3, `bytes/op −5.18%`), `c512_1k_t8` `+0.25%` (2/3), `c16_1k` `+0.42%` (3/3), and `pitr_c512_1k_512m_t8` `+1.29%` (3/3); Diag `c512_1k_t12` showed `frames/SQE 3.125 → 3.746` (`+19.88%`) and `c512_256b_t12` showed `packed_tickets/packed_frame 5.963 → 6.514` (`+9.25%`).

## Decision and follow-up

At 1 KiB, sampled placement calls rose from 911 to 1,541. Placed tickets increased from 7,971 to 9,142, so tickets per placement call fell from 8.75 to 5.93 even as tickets per sampled loop increased. At 256 B the second pass rarely produced a frame. Together with the [short-wait results](../z3-v8-step3-r6c1-coalescing-20261227/README.md), the Release results do not justify another Z3 gate trial or the maintenance cost of a second pass. This decision covers the tested designs.

Prioritize R6b. Compare linked FRONTIER write and DATASYNC against the existing sequence, then independently compare DEFER_TASKRUN against the same baseline. Check short writes, partial submissions, cancellation, CQE order, buffer lifetime, poison propagation and recovery before benchmarking. Measure actual submissions, wakeups and durable latency. Track R6a-2 group scans and R7 wakeups and progress-ring locking separately.
