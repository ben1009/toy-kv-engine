# RFC 041 Z3 4-Mode Sequencer Critical-Section Attribution Report (2026-12-29)

Clean 64-run single-NVMe experiment on `main` commit
`15b60c372041355db588210002e0fc5f41b715df` (immediately after PR #939, which
added `#[cfg(feature = "bench")]` sequencer substage attribution with
`outer_only` parity, post-lock sample commit, and generation-fenced resets).

- **Matrix**: 64 runs total (`C1024`: 4 counterbalanced rounds × 3 arms
  `A/B/E` × 4 modes = 48 runs; `C2048`: 2 counterbalanced rounds × 2 priority
  arms `B/E` × 4 modes = 16 runs), zero source patches
  (`source_patch_sha256: null`).
- **Archive**: verified off-repo (`seq-attr-z3.tgz`, 17 MiB, SHA-256
  `055ee7ebc3550aa41ba9a8df6829350c2ed4077a3866cb232d372085091889cc`),
  `summary.json` `complete: true` (`64/64`), `remote-exit.json`
  `failed: false` (`64/64`), all 64 `{result.json, run-metadata.json}` pairs
  verified with `rc=0`.
- **Sample quality**: **0 dropped producer samples, 0 dropped thread samples,
  0 incomplete samples, 0 combiner-delegate samples** across all 32 sampled runs
  (`outer_only` and `full_attr`, `sample_every = 256`).
- **Scope**: single NVMe (`/dev/nvme1n1`, `ext4 rw,noatime`) on one Z3 host. No
  production parameter or algorithm changes.

## Executive Summary

1. **The PR #938 `381k TPS` sequencer-ceiling estimate must be withdrawn —
   observed `write_lock` hold time is much shorter than `2.63 µs`.**
   - In `outer_only` (`sample_every = 256`, no nested timers), mean
     `sequencer_hold` wall time is **`1.68 µs` (`B`: `L=2 P=4`, `p50 = 1.51 µs`)**
     and **`1.88 µs` (`E`: `L=4 P=6`, `p50 = 1.58 µs`)** (`2.05 µs` /
     `p50 = 1.77 µs` on `A`).
   - Treat `outer_only` as a directional observation rather than a hard ceiling:
     it still includes `bench`-build and outer `CLOCK_THREAD_CPUTIME_ID`
     overhead while omitting mutex acquisition, release, and lock-handoff
     costs outside the inner timer boundary. Subtracting an estimated clock
     floor and taking `1 / t` yields only an idealized rough bound, not a
     measured throughput ceiling. What the data cleanly establishes is that
     PR #938's `2.63 µs` / `381k TPS` estimate was heavily inflated by
     `bench` + `--profile` + `mutex_lock_sample_every=64` overhead.
2. **Nested `CLOCK_THREAD_CPUTIME_ID` timers inflate `full_attr`
   `sequencer_hold` by `6.23×–6.78×` (`+9.58 to +10.72 µs`).**
   - Every single shortest substage (`check_routable`, `recorded_at`,
     `reserve_ts`, `admit_deferred_alloc`, `admit_frame_job_construct`) has a
     floor of `min ~297–342 ns`, `p50 ~461–550 ns` — dominated by clock-read
     overhead rather than actual work.
   - Across all 5 cells, `full_attr` inflates `sequencer_hold` from
     `1,679–2,051 ns` (`outer_only`) to `11,270–12,774 ns` (`full_attr`), while
     also reducing throughput by `−1.15%` to `−2.47%` relative to `outer_only`.
3. **The `#[cfg(feature = "bench")]` build itself costs `−4.10%` to `−13.03%`
   TPS (`bench_off` vs `release`), even with all attribution flags disabled.**
   - `outer_only` at `sample_every = 256` adds essentially zero TPS overhead
     relative to `bench_off` (`−0.68%` to `+2.23%`, within run noise).
4. **CPU distribution and `B` vs `E` queueing shift at `~372–382k TPS`.**
   - In `Release`, `C1024 B` (`L=2, W=512, P=4`) burns **`969.8%` total Tokio
     worker CPU (`9.70` of 12 workers busy, `25.66 µs/op`)** + **`160.3%` WAL
     worker CPU (`1.60` cores, `4.24 µs/op`)** = `11.30` cores
     (`30.552 µs` process CPU/op). Note that Tokio worker CPU includes
     sequencer-internal execution, lock spin/contention, and all other Tokio
     producer work — and `9.70` of 12 workers busy does not by itself prove the
     Tokio pool is saturated.
   - Moving from `B` (`L=2, W=512, P=4`) to `E` (`L=4, W=1024, P=6`) increases
     WAL worker CPU/op by **`+63.0%`** (`4.24 → 6.91 µs/op`, `1.60 → 2.57`
     cores) with flat/slightly lower throughput (`377.9k → 372.4k` TPS).
   - `E` also shows much higher `sequencer_wait` (mean `1,632 → 4,348 ns`,
     `2.66×`; `p90` `2,365 → 11,823 ns`, `5.00×`; `p99` `21.47 → 50.61 µs`,
     `2.36×`). Because `B` and `E` simultaneously change **`L` (`2 → 4`), total
     `W` (`512 → 1024`), and `P` (`4 → 6`)**, this wait jump reflects the
     combined `L/W/P` shift and cannot be attributed to `P=6` alone without
     holding `L` and `W` fixed.
   - Outside `write_lock`, in `full_attr` mode (which includes one timer pair
     around the call; `frame_finish_wall_ns` is `0.0` in `outer_only`),
     `frame_job.finish()` measures **`4.76–5.20 µs`** on multi-lane arms
     `B`/`E` (do not compare this directly as a ratio against `outer_only`
     `sequencer_hold`, since they come from different instrumentation modes).

## Host, Build, and Caveats

| Item | Value |
| --- | --- |
| Machine | `z3-highmem-16-highlssd` (16 vCPUs, Intel Xeon Platinum 8481C @ 2.70 GHz, 131,895,676 KiB RAM) |
| Kernel | `7.0.0-1022-gcp` (`x86_64`) |
| Storage | Single NVMe `/dev/nvme1n1` (`ext4 rw,noatime`, mdadm RAID0 stopped and reformatted prior to runs) |
| Source commit | `15b60c372041355db588210002e0fc5f41b715df` (clean, no patch) |
| `release` binary | `--locked --release --no-default-features --bin write-perf` (`sha256: 09f8d263...`, `55.55 s`) |
| `bench` binary | `--locked --release --features bench --bin write-perf` (`sha256: bb892995...`, `48.93 s`) |
| Toolchain note | `host-metadata.json` recorded default `rustc 1.101.0` before Cargo auto-installed repo-pinned `nightly-2026-12-01` (`1.102.0-nightly`, `75a3786af 2026-11-30`) during build |
| Workload | `wal_async_point`, `--value-size 1024`, `--tokio-threads 12`, `--pitr-max-segment-bytes 1073741824` (1 GiB), `--target-sst-size 2147483648` (2 GiB), `--latency-sample-every 10`, `--timed-steady --warmup-secs 0 --measurement-secs 2`, no `--profile` |
| Cloud lifecycle | Provisioned on an isolated VPC/subnet with `/32` SSH rule; destroyed cleanly via `terraform destroy` (`5 destroyed`) after local archive verification; all 6 `gcloud` resource checks (`instances`, `disks`, `addresses`, `firewall-rules`, `subnets`, `networks`) returned empty |

### Arms and Modes

| Arm | Lanes (`L`) | `W/Lane` | Total `W` | Global `P` | `v8_header_flags` | PITR Budget |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `A` | 1 | 512 | 512 | 4 | 1 | 5 GiB |
| `B` | 2 | 256 | 512 | 4 | 3 | 10 GiB |
| `E` | 4 | 256 | 1024 | 6 | 3 | 20 GiB |

| Mode | Binary | Flags / Env |
| --- | --- | --- |
| `release` | `release` (`--no-default-features`) | None |
| `bench_off` | `bench` (`--features bench`) | `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0` |
| `outer_only` | `bench` (`--features bench`) | `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`, `TOYKV_BENCH_V8_SEQ_DIAG_OUTER_ONLY=1`, `--wal-cpu-attribution-sample-every 256` |
| `full_attr` | `bench` (`--features bench`) | `TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0`, `TOYKV_BENCH_V8_SEQ_DIAG_OUTER_ONLY=0`, `--wal-cpu-attribution-sample-every 256` |

### Caveats

1. **Incremental `.seal` mismatch (`A` vs `B`/`E`)**: Single-lane Arm `A`
   (`v8_header_flags=1`) runs with incremental `.seal` enabled; multi-lane arms
   `B`/`E` (`v8_header_flags=3`) do not. Treat `A` as a single-lane reference.
2. **`producer_total` scope mismatch (`A` vs `B`/`E`)**: On single-lane `L=1`,
   `finish_before_await()` commits `cpu_attribution` before
   `finish_v8_point_put_submission`, so `frame_finish` is `0.0 ns` and excluded
   from `producer_total`. On multi-lane `L=2/4`, `frame_job.finish()` runs
   inside `producer_total` right after releasing `write_lock_guard` and
   `preparation`.
3. **Zero-valued substages on the native async path**: `admit_reserve_resources`,
   `admit_data_buffer_acquire`, `admit_ticket_resources`, and
   `admit_register_callback` are all `0.0 ns` because `point_scratch`
   pre-reserves ledger/buffer quota outside `write_lock` and Deferred Placement
   skips the register callback. `admit_wal_finish` is populated on `L=1` (`A`)
   via `wal.rs` and `0.0 ns` on `L=2/4` (`B`/`E`).
4. **Reset race not exercised**: All runs use `--warmup-secs 0`, so the minor
   `begin` vs `reset` sequence-skip note from PR #939 review does not apply.
5. **Frozen runner script limitations**: `run_seq_attr_z3.py` is archived
   verbatim as exact provenance for the 64 completed runs (executed in a fresh
   results directory; all 32 sampled runs reported `0` dropped producer and `0`
   dropped thread samples). Future runner copies should raise on nonzero
   `dropped_producer_samples` / `dropped_thread_samples` and unlink stale
   `summary.json`, `remote-exit.json`, and `attribution_summary.json` before
   `pin_cpus()` / `resolve_single_nvme()`.

## 1. Four-Mode Perturbation Table

### Mean Throughput, Latency, CPU, and Storage

| Cell / Arm | Mode | TPS Mean | Δ vs `release` | Δ vs prev mode | P50 (ms) | P99 (ms) | P99.9 (ms) | CPU (µs/op) | WAL CPU | Tokio CPU | RSS (MiB) | NVMe MiB/s | NVMe IOPS | Write Await (ms) | Util |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `C1024 A` | `release` | `303,113.2` | — | — | `3.322` | `4.988` | `6.104` | `37.405` | `90.9%` | `900.6%` | `820.8` | `882.58` | `34,539.0` | `0.025` | `67.97%` |
| `C1024 A` | `bench_off` | `263,626.2` | `−13.03%` | `−13.03%` | `3.826` | `5.534` | `6.483` | `42.590` | `93.4%` | `898.3%` | `719.7` | `772.86` | `31,901.8` | `0.025` | `68.60%` |
| `C1024 A` | `outer_only` | `261,845.9` | `−13.61%` | `−0.68%` | `3.850` | `5.564` | `6.813` | `42.724` | `93.1%` | `895.6%` | `717.8` | `767.71` | `31,286.8` | `0.025` | `69.34%` |
| `C1024 A` | `full_attr` | `258,842.6` | `−14.61%` | `−1.15%` | `3.900` | `5.540` | `6.462` | `42.839` | `93.7%` | `884.8%` | `709.0` | `761.36` | `32,043.1` | `0.024` | `70.11%` |
| `C1024 B` | `release` | `377,944.9` | — | — | `2.630` | `4.612` | `5.405` | `30.552` | `160.3%` | `969.8%` | `948.8` | `1,240.93` | `81,240.2` | `0.023` | `80.82%` |
| `C1024 B` | `bench_off` | `353,090.2` | `−6.58%` | `−6.58%` | `2.839` | `4.919` | `6.082` | `32.742` | `166.9%` | `967.2%` | `891.3` | `1,138.73` | `65,894.2` | `0.024` | `77.81%` |
| `C1024 B` | `outer_only` | `360,953.4` | `−4.50%` | `+2.23%` | `2.782` | `4.740` | `5.501` | `32.188` | `167.3%` | `970.6%` | `912.1` | `1,157.34` | `65,353.1` | `0.023` | `78.45%` |
| `C1024 B` | `full_attr` | `352,370.7` | `−6.77%` | `−2.38%` | `2.853` | `4.783` | `5.608` | `32.599` | `167.1%` | `959.1%` | `891.5` | `1,134.74` | `64,783.4` | `0.023` | `77.86%` |
| `C1024 E` | `release` | `372,365.6` | — | — | `2.661` | `4.738` | `5.495` | `32.380` | `257.4%` | `909.1%` | `937.8` | `1,560.90` | `157,054.6` | `0.022` | `95.32%` |
| `C1024 E` | `bench_off` | `357,113.4` | `−4.10%` | `−4.10%` | `2.776` | `4.662` | `5.444` | `34.361` | `271.2%` | `919.5%` | `902.5` | `1,457.58` | `140,813.6` | `0.022` | `94.47%` |
| `C1024 E` | `outer_only` | `361,980.3` | `−2.79%` | `+1.36%` | `2.736` | `4.511` | `5.357` | `33.912` | `269.2%` | `922.5%` | `917.9` | `1,457.79` | `138,742.8` | `0.023` | `94.62%` |
| `C1024 E` | `full_attr` | `353,438.6` | `−5.08%` | `−2.36%` | `2.805` | `4.457` | `5.241` | `34.556` | `269.6%` | `915.0%` | `895.5` | `1,442.50` | `139,571.8` | `0.022` | `94.36%` |
| `C2048 B` | `release` | `376,129.9` | — | — | `5.426` | `9.945` | `11.092` | `30.505` | `154.7%` | `968.6%` | `951.8` | `1,223.38` | `76,639.1` | `0.024` | `79.61%` |
| `C2048 B` | `bench_off` | `353,909.3` | `−5.91%` | `−5.91%` | `5.722` | `10.397` | `11.293` | `32.633` | `164.4%` | `965.7%` | `901.5` | `1,131.74` | `63,523.4` | `0.024` | `76.61%` |
| `C2048 B` | `outer_only` | `356,786.7` | `−5.14%` | `+0.81%` | `5.690` | `10.432` | `11.453` | `32.422` | `165.0%` | `969.0%` | `909.5` | `1,137.11` | `62,586.8` | `0.024` | `76.77%` |
| `C2048 B` | `full_attr` | `351,526.9` | `−6.54%` | `−1.47%` | `5.749` | `10.391` | `11.265` | `32.692` | `165.3%` | `961.8%` | `897.6` | `1,126.43` | `62,919.6` | `0.024` | `77.27%` |
| `C2048 E` | `release` | `381,755.1` | — | — | `5.123` | `9.680` | `11.522` | `31.550` | `245.5%` | `918.9%` | `967.4` | `1,516.09` | `138,574.8` | `0.022` | `92.97%` |
| `C2048 E` | `bench_off` | `361,581.5` | `−5.28%` | `−5.28%` | `5.295` | `10.790` | `12.616` | `33.682` | `255.5%` | `928.5%` | `921.5` | `1,389.30` | `118,683.2` | `0.022` | `90.99%` |
| `C2048 E` | `outer_only` | `364,319.4` | `−4.57%` | `+0.76%` | `5.243` | `10.712` | `12.587` | `33.323` | `249.8%` | `929.4%` | `929.4` | `1,383.99` | `115,864.6` | `0.022` | `91.15%` |
| `C2048 E` | `full_attr` | `355,326.7` | `−6.92%` | `−2.47%` | `5.131` | `11.777` | `13.195` | `33.828` | `243.3%` | `926.0%` | `907.5` | `1,334.36` | `107,507.4` | `0.022` | `90.09%` |

### `Release` Core Budget Breakdown

| Cell / Arm | Release TPS | Process CPU/op | Tokio CPU (per op) | WAL Worker CPU (per op) | Tokio + WAL Cores |
| --- | ---: | ---: | ---: | ---: | ---: |
| `C1024 A` | `303,113.2` | `37.405 µs` | `900.6%` (`29.71 µs/op`) | `90.9%` (`3.00 µs/op`) | `9.92` |
| `C1024 B` | `377,944.9` | `30.552 µs` | `969.8%` (`25.66 µs/op`) | `160.3%` (`4.24 µs/op`) | `11.30` |
| `C1024 E` | `372,365.6` | `32.380 µs` | `909.1%` (`24.41 µs/op`) | `257.4%` (`6.91 µs/op`) | `11.67` |
| `C2048 B` | `376,129.9` | `30.505 µs` | `968.6%` (`25.75 µs/op`) | `154.7%` (`4.11 µs/op`) | `11.23` |
| `C2048 E` | `381,755.1` | `31.550 µs` | `918.9%` (`24.07 µs/op`) | `245.5%` (`6.43 µs/op`) | `11.64` |

### `sequencer_hold` Probe Inflation (`outer_only` vs `full_attr`)

| Cell / Arm | `outer_only` Hold Mean (ns) | `full_attr` Hold Mean (ns) | Inflation | Ratio |
| --- | ---: | ---: | ---: | ---: |
| `C1024 A` | `2,051.0` | `12,773.9` | `+10,722.9 ns` | `6.23×` |
| `C1024 B` | `1,679.2` | `11,386.3` | `+9,707.1 ns` | `6.78×` |
| `C1024 E` | `1,875.0` | `12,076.5` | `+10,201.5 ns` | `6.44×` |
| `C2048 B` | `1,687.7` | `11,270.3` | `+9,582.6 ns` | `6.68×` |
| `C2048 E` | `1,823.9` | `11,844.1` | `+10,020.2 ns` | `6.49×` |

## 2. Outer-only Sequencer Timings (ns)

All inner substages verified exact `0` across every `outer_only` sample.

| Group | `n` | `sequencer_wait` wall mean / p50 / p90 / p99 | `sequencer_hold` wall mean / p50 / p90 / p99 | `sequencer_hold` cpu mean / p50 / p99 | `producer_total` wall mean | Post-lock `producer_total − wait − hold` |
| --- | ---: | --- | --- | --- | ---: | ---: |
| `C1024 A` | `8,210` | `2,354.1 / 819.0 / 2,981.3 / 28,847.8` | `2,051.0 / 1,765.0 / 2,294.0 / 10,278.2` | `2,009.1 / 1,837.0 / 6,087.5` | `6,866.2` | `2,461.1` (no `frame_finish`) |
| `C1024 B` | `11,306` | `1,632.4 / 602.0 / 2,364.5 / 21,471.7` | `1,679.2 / 1,514.0 / 1,903.0 / 4,986.4` | `1,669.5 / 1,544.0 / 4,995.6` | `9,596.2` | `6,284.6` (incl. `frame_finish`) |
| `C1024 E` | `11,337` | `4,347.7 / 793.0 / 11,822.6 / 50,608.8` | `1,875.0 / 1,577.0 / 1,983.4 / 10,327.8` | `1,792.1 / 1,609.0 / 7,099.5` | `13,615.8` | `7,393.1` (incl. `frame_finish`) |
| `C2048 B` | `5,597` | `1,547.2 / 611.0 / 2,338.6 / 20,985.8` | `1,687.7 / 1,528.0 / 1,918.0 / 4,256.1` | `1,671.1 / 1,563.0 / 4,335.3` | `9,625.3` | `6,390.4` (incl. `frame_finish`) |
| `C2048 E` | `5,712` | `4,236.2 / 869.5 / 11,697.0 / 49,199.1` | `1,823.9 / 1,595.0 / 2,031.9 / 8,040.1` | `1,792.7 / 1,630.5 / 5,827.1` | `13,503.3` | `7,443.3` (incl. `frame_finish`) |

Key observation: `B` (`L=2, total W=512, P=4`) and `E` (`L=4, total W=1024,
P=6`) have nearly identical `sequencer_hold` medians (`1,514` vs `1,577 ns`,
`+63 ns`), yet `E` shows `sequencer_wait` `p90` rising from
**`2.36 µs → 11.82 µs` (`5.00×`)** and `p99` from **`21.47 µs → 50.61 µs`
(`2.36×`)**. Because `L`, `W`, and `P` all change between `B` and `E`, this
increase cannot be attributed to `P=6` alone without a controlled experiment
holding `L` and `W` fixed.

## 3. `full_attr` Substage Breakdown (Inflated by Nested Clocks)

Values below include nested `CLOCK_THREAD_CPUTIME_ID` overhead (`~460–550 ns`
per child timer pair; `min` of the shortest substages is `297–342 ns`). Compare
relative shares and `p99` tails across arms — do **not** read raw `full_attr`
means as real uninstrumented wall time.

### `C1024` Wall Mean / p99 (CPU Mean) in ns

| Substage / Residual | `C1024 A` (`n=8,114`) | `C1024 B` (`n=11,036`) | `C1024 E` (`n=11,071`) |
| --- | ---: | ---: | ---: |
| `sequencer_wait` | `2,354.3 / 28,036.3` (`1,541.4`) | `1,562.6 / 22,331.2` (`1,162.1`) | `4,275.4 / 50,072.8` (`1,888.7`) |
| `sequencer_hold` | `12,773.9 / 24,984.1` (`12,606.5`) | `11,386.3 / 21,606.9` (`11,307.8`) | `12,076.5 / 27,808.7` (`11,824.8`) |
| `commit_setup` | `2,477.0 / 2,981.6` (`2,467.6`) | `3,110.2 / 3,852.9` (`3,108.7`) | `3,344.9 / 9,060.1` (`3,306.4`) |
| `  check_routable` | `0.0` | `482.4 / 629.3` (`503.7`) | `561.2 / 779.3` (`584.0`) |
| `  recorded_at` | `589.6 / 771.0` (`601.0`) | `550.1 / 713.6` (`561.5`) | `581.5 / 761.3` (`591.9`) |
| `  reserve_ts` | `496.3 / 681.7` (`510.9`) | `475.9 / 676.0` (`486.6`) | `507.5 / 728.0` (`513.9`) |
| `  RES commit_setup_unattributed` | `1,391.1 / 1,615.0` (`1,355.7`) | `1,601.8 / 1,828.0` (`1,556.9`) | `1,694.7 / 5,241.6` (`1,616.7`) |
| `admission` | `8,720.7 / 20,354.7` (`8,584.7`) | `6,887.0 / 15,371.5` (`6,838.4`) | `7,272.4 / 20,424.8` (`7,094.4`) |
| `  coordinator_enter_and_alloc_lock` | `847.0 / 9,602.0` (`724.4`) | `705.7 / 2,925.2` (`672.2`) | `810.8 / 5,888.3` (`720.4`) |
| `  deferred_alloc` | `499.7 / 662.0` (`513.5`) | `499.6 / 655.6` (`510.3`) | `519.2 / 669.3` (`521.5`) |
| `  ticket_publish_and_signal` | `819.3 / 1,201.7` (`785.2`) | `715.7 / 1,037.6` (`682.1`) | `713.5 / 1,006.0` (`677.6`) |
| `  state_drop` | `986.0 / 3,745.6` (`983.8`) | `658.5 / 3,090.2` (`659.7`) | `677.7 / 3,165.7` (`670.6`) |
| `  frame_job_construct` | `459.6 / 577.0` (`475.2`) | `467.4 / 587.0` (`485.4`) | `492.3 / 605.3` (`501.9`) |
| `  wal_finish` | `504.8 / 651.7` (`510.4`) | `0.0` | `0.0` |
| `  RES admission_unattributed` | `4,604.2 / 8,389.0` (`4,592.2`) | `3,840.1 / 8,872.0` (`3,828.6`) | `4,058.8 / 10,171.5` (`4,002.5`) |
| `RES sequencer_hold_unattributed` | `1,576.2 / 1,809.9` (`1,554.2`) | `1,389.1 / 1,588.7` (`1,360.7`) | `1,459.2 / 3,076.8` (`1,423.9`) |
| **`frame_finish` (outside lock)** | `0.0` (excluded on `L=1`) | **`4,755.9 / 11,350.5` (`4,747.3`)** | **`5,195.2 / 14,898.3` (`5,103.8`)** |
| `producer_total` | `18,872.1 / 47,821.2` (`17,634.6`) | `21,905.3 / 46,119.7` (`21,153.3`) | `26,238.7 / 77,714.2` (`23,070.7`) |

### `C2048` Wall Mean / p99 (CPU Mean) in ns

| Substage / Residual | `C2048 B` (`n=5,517`) | `C2048 E` (`n=5,573`) |
| --- | ---: | ---: |
| `sequencer_wait` | `1,625.1 / 22,680.1` (`1,187.9`) | `3,775.8 / 45,989.0` (`1,919.7`) |
| `sequencer_hold` | `11,270.3 / 19,619.6` (`11,214.4`) | `11,844.1 / 24,048.2` (`11,712.8`) |
| `commit_setup` | `3,101.8 / 3,749.5` (`3,101.8`) | `3,273.4 / 8,624.0` (`3,262.8`) |
| `admission` | `6,792.7 / 14,282.6` (`6,760.0`) | `7,122.6 / 17,289.2` (`7,044.3`) |
| `  coordinator_enter_and_alloc_lock` | `676.2 / 2,599.4` (`660.0`) | `753.4 / 3,632.6` (`699.1`) |
| `  state_drop` | `639.7 / 2,984.9` (`642.7`) | `647.5 / 3,057.8` (`650.3`) |
| `  RES admission_unattributed` | `3,793.0 / 7,125.2` (`3,788.8`) | `3,998.7 / 9,885.4` (`3,978.2`) |
| **`frame_finish` (outside lock)** | **`4,733.4 / 10,631.0` (`4,747.2`)** | **`5,016.2 / 14,063.6` (`4,968.5`)** |
| `producer_total` | `21,833.3 / 46,262.3` (`21,104.3`) | `25,231.5 / 72,482.8` (`22,799.2`) |

### Notable `p99` Investigation Signals Inside `sequencer_hold`

The timer overhead floor is flat (`p50 ~461–550 ns`, `p99 ~577–793 ns` on
`check_routable`, `recorded_at`, `reserve_ts`, `deferred_alloc`,
`frame_job_construct`). Three buckets sit far above that timer floor and serve
as `p99` investigation signals (not isolated lock-wait measurements):

1. `admit_coordinator_enter_and_alloc_lock`: `p99 = 9.60 µs` (`A`), `2.93 µs`
   (`B`), `5.89 µs` (`E`) — candidate per-lane coordinator contention signal
   that also spans two lock waits plus state checks and bookkeeping.
2. `admit_state_drop`: `p99 = 3.75 µs` (`A`), `3.09 µs` (`B`), `3.17 µs` (`E`)
   — `DurabilityStateGuard::drop` refill and waker-collection work (not pure
   lock wait).
3. `admission_unattributed`: `p99 = 8.39 µs` (`A`), `8.87 µs` (`B`), `10.17 µs`
   (`E`) — untimed remainder inside `admit_single_with_credit_inner` (above its
   `~3.8 µs` baseline; may include instrumentation overhead and does not
   isolate contention).

## Recommendation: Next Investigation Order

Defer splitting `write_lock` for now and focus on where CPU time actually sits,
using single-stage low-overhead timing paired with frame-pointer `perf` call
stacks (no production algorithm changes in the next attribution PR):

| Priority | Target |
| --- | --- |
| **P0** | `frame_job.finish()` internal CPU attribution (`full_attr`: `4.76–5.20 µs` incl. one timer pair, outside `write_lock` on multi-lane) |
| **P0** | `SkipList` insertion and MemTable publication |
| **P1** | `InlineOrDetach`, future polling, and waker overhead |
| **P1** | Cross-lane MVCC publication |
| **P2** | Sequencer-internal `p99` investigation signals (`admit_coordinator_enter_and_alloc_lock` `2.93–9.60 µs` incl. non-lock work; `admit_state_drop` `3.09–3.75 µs` refill/waker drop work) |

### Instrumentation Hygiene

- Do not use nested `CLOCK_THREAD_CPUTIME_ID` timers to estimate real hold
  times (`6.23×–6.78×` inflation). Prefer `outer_only` for relative hold-time
  checks and single-substage or monotonic-only probes plus frame-pointer `perf`
  for inner attribution.
- Any isolated `P=4` vs `P=6` comparison must hold `L` and `W` fixed.

## Artifacts in This Directory

- `runs.csv` — 64 per-run summary rows (throughput, latency, CPU, RSS, single-NVMe window iostats, attribution counters).
- `attribution_summary.json` — aggregated 4-mode statistics, substage mean/p50/p90/p99/min/max, and unattributed residuals.
- `plan.json` — full 64-run counterbalanced schedule.
- `builds.json` — clean `release` and `bench` build metadata and SHA-256 checksums.
- `host-metadata.json` — hardware, kernel, mount, and commit metadata.
- `summary.json`, `remote-exit.json` — completeness and exit verification records.
- `run_seq_attr_z3.py` — exact runner script used on the Z3 host.
