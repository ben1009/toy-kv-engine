# RFC 039 Guardrail Qualification: Default `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8` vs `1` (30 Non-`bench` Release Runs, `c4-standard-24-lssd`, 2026-12-17)

## Verdict & Key Findings

**In 30 unprofiled non-`bench` Release runs on PR #765 head commit `40c7f94e` (5 workloads × 2 arms × 3 counterbalanced reps on `c4-standard-24-lssd` pinned to 16 vCPUs via `taskset -c 0-15` on 4× Local SSD RAID-0, zero VM-only patches), the default `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8` (`worker_durability_enabled && IoUring` worker fsync) passed the throughput guardrail: no workload regressed TPS by >3% (worst `bench_s` paired median `-0.28%` on `batch64_t16`), `blocking_c128` gained `+10.46%`, and `async_c128_long` gained `+26.14%` (`124,799.4 -> 157,484.2 ops/s`, `3/3` wins). P99.9 tail latency remains an open follow-up item.**

1. **Formal 5-workload guardrail comparison (`armB_default8` vs `armA_wv1`, non-`bench` Release)**:
   - `blocking_c128` (`Direct Tokio=0`, `128` threads): `129,669.4 -> 143,132.1 ops/s` (`+10.46%` paired, `3/3` wins, `el +11.11%`), `76.59 -> 74.12 µs` CPU/put (`-2.38%`), `2.020 -> 1.950 ms` P99 (`-4.05%`), `3.467 -> 3.079 ms` P99.9 (`-10.75%`), `62,645 -> 32,433` NVMe writes (`-48.23%`), `13.59 -> 26.35 KiB/write` (`+93.91%`), `4.58 -> 1.50` `QD_bn` (`-67.31%`).
   - `batch16_t16` (`wal_batch_concurrent`, `--wal-batch-size 16`, `16` threads): `470,869.4 -> 471,205.5 ops/s` (`+2.75%` paired, `2/3` wins, `el +1.32%`), `6.68 -> 6.51 µs` CPU/put (`-2.59%`), `1.183 -> 1.371 ms` P99 (`+25.72%` paired), `3.208 -> 2.091 ms` P99.9 (`-34.81%`), `19,091 -> 16,067` NVMe writes (`-15.84%`), `44.61 -> 53.03 KiB/write` (`+18.75%`), `1.38 -> 1.13` `QD_bn` (`-18.11%`).
   - `batch64_t16` (`wal_batch_concurrent`, `--wal-batch-size 64`, `16` threads): `625,701.2 -> 626,933.9 ops/s` (`-0.28%` paired, `1/3` wins, `el +0.45%`), `5.06 -> 4.86 µs` CPU/put (`-3.51%`), `3.642 -> 2.914 ms` P99 (`-21.89%`), `3.824 -> 3.185 ms` P99.9 (`-23.71%`), `10,235 -> 9,328` NVMe writes (`-8.87%`), `68.55 -> 75.16 KiB/write` (`+9.65%`), `2.06 -> 1.99` `QD_bn` (`-3.58%`).
   - `mixed_t16` (`wal_mixed_point_batch`, `--mixed-batch-threads 4 --wal-batch-size 16`, `16` threads): `191,187.9 -> 195,175.4 ops/s` (`+2.09%` paired, `3/3` wins, `el +2.19%`), `13.00 -> 13.04 µs` CPU/put (`+0.97%`), `1.216 -> 1.264 ms` P99 (`+0.48%`), `2.223 -> 2.350 ms` P99.9 (`-11.15%`), `18,536 -> 14,728` NVMe writes (`-20.03%`), `20.64 -> 25.97 KiB/write` (`+24.84%`), `1.40 -> 1.04` `QD_bn` (`-25.61%`).
   - `async_c128_long` (`Direct Tokio=1`, `128` threads, `--num 130000`): `124,799.4 -> 157,484.2 ops/s` (`+26.14%` paired, `3/3` wins, `el +21.43%`), `37.66 -> 36.48 µs` CPU/put (`-4.60%`), `1.806 -> 1.643 ms` P99 (`-8.37%`), `2.287 -> 2.514 ms` P99.9 (`+1.67%` paired), `58,817 -> 40,144` NVMe writes (`-31.68%`), `18.76 -> 27.65 KiB/write` (`+46.89%`), `3.21 -> 1.71` `QD_bn` (`-44.02%`). Total NVMe bytes written stayed essentially flat (`1,077.6 -> 1,081.6 MiB`, `+0.35%` paired median across `+0.25% / +0.35% / +0.37%`) while write count fell `-31.68%`, showing the throughput gain came from fewer, larger I/O requests rather than fewer bytes written.

2. **Tail-latency & caveats**:
   - `async_c128_long` used `--num 130000` (`1,064,976,384` bytes, below the `1 GiB` PITR segment limit; `--num 500000` exceeded `1 GiB`), running for only `1.04 s` median `bench_s` on `armA_wv1` (`1.048 / 1.042 / 1.029 s`) and `0.83 s` median `bench_s` on `armB_default8` (`0.833 / 0.825 / 0.816 s`). It is therefore a short single-segment run rather than a sustained SSD-saturation or long-horizon tail-latency soak test.
   - `async_c128_long` P99.9 rose in `2/3` paired reps (`+1.67%`, `-8.31%`, `+53.77%`; paired median `+1.67%`, rep 2 spike to `3.426 ms`) while P99 improved `-8.37%`. This 3-rep sample does **not** rule out persistent tail-latency regression, and P99.9 remains tracked as follow-up alongside the 4/5 regression pattern in the earlier 50-run `100K` matrix ([`rfc-039-writev-ab50-gcp-20261217`](../rfc-039-writev-ab50-gcp-20261217/README.md)).
   - `batch16_t16` P99 showed noisy per-rep swings (`+25.72%`, `-6.42%`, `+36.63%`; paired median `+25.72%`), while `batch16_t16` P99.9 improved `-34.81%` (`3.208 -> 2.091 ms`).
   - `QD_bn` in this report uses `(nvme_time_in_queue_ms / 1000.0) / bench_s` for consistency with `rfc-039-writev-ab50-gcp-20261217`.

---

## Test Setup & Provenance

- **Commit**: `40c7f94e182dbe1025b67ff6f8a1385978dd1bc1` (PR #765, zero VM-only patches)
- **Common flags**: `--path /mnt/test-ssd/work/db --tokio-threads 8 --pitr-format v8 --wal --pitr --wal-io-mode parallel --value-size 1024 --compaction none --latency-sample-every 10 --output json`
- **Common env**: `TOYKV_WAL_V8_DURABILITY_MODE=native_async`, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`, `TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=128`, `TOYKV_WAL_V8_NATIVE_PREP_PERMITS=16`, `TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER=0`, `TOYKV_WAL_V8_EXTENT_LOOKAHEAD=1`, `TOYKV_WAL_V8_EXTENT_WINDOW_KIB=1024`
- **Workloads (3 counterbalanced reps per arm, 30 formal runs)**:
  - `blocking_c128`: `wal_async_point --threads 128 --num 100000` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=0`)
  - `batch16_t16`: `wal_batch_concurrent --threads 16 --num 320000 --wal-batch-size 16` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`)
  - `batch64_t16`: `wal_batch_concurrent --threads 16 --num 320000 --wal-batch-size 64` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`)
  - `mixed_t16`: `wal_mixed_point_batch --threads 16 --num 100000 --mixed-batch-threads 4 --wal-batch-size 16` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`)
  - `async_c128_long`: `wal_async_point --threads 128 --num 130000` (`TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT=1`)
- **Arms (same binary, switched via env)**:
  - `armA_wv1`: `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=1`
  - `armB_default8`: `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS` unset (exercising the new default `8`)
- **Host**: GCP `c4-standard-24-lssd` (24 vCPUs, Intel Granite Rapids, Ubuntu 24.04, 4× 375 GiB Local SSDs in RAID-0, `ext4` mounted at `/mnt/test-ssd`, `us-east1-b`), pinned via `taskset -c 0-15` (16 vCPUs)
- **Binary**: non-`bench` Release (`--no-default-features`, verified `wal_runtime_counters_available: false` in all 30 run JSONs)
- **Raw archive verification**: `30/30` completed (`summary.json`: `complete: true`, `planned_runs: 30`, `completed_runs: 30`, `failed_runs: 0`; `remote-exit.json`: `failed: false`, `runs_started: 30`), archive SHA-256 `0cb0f07ee9788f9588a0de25b8b934138ade5e63bb6fa1e464f04497da1f6be4`.
- **Cloud cleanup**: All 5 temporary Terraform-managed GCP resources were destroyed and verified absent (`[]` across `instances`, `disks`, `firewall-rules`, `networks`, and `networks subnets`).

Artifacts in this directory:
- [`runs.csv`](runs.csv) — all 30 formal non-`bench` run records and `/proc/diskstats` metrics
- [`summary_medians.csv`](summary_medians.csv) — 10 workload×arm 3-rep medians plus 5 paired `armB_default8_vs_A` deltas

---

## Formal Medians (30 Non-`bench` Release Runs, 3 Reps Each)

| Workload | Arm | TPS `bench_s` | TPS `elapsed_s` | CPU/put (µs) | P99 (ms) | P99.9 (ms) | NVMe Writes | `KiB/write` | `QD_bn` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `blocking_c128` | `armA_wv1` | 129,669.4 | 105,914.1 | 76.59 | 2.020 | 3.467 | 62,645 | 13.59 | 4.58 |
| `blocking_c128` | `armB_default8` | **143,132.1** | **119,504.6** | **74.12** | **1.950** | **3.079** | **32,433** | **26.35** | **1.50** |
| `batch16_t16` | `armA_wv1` | 470,869.4 | 365,769.8 | 6.68 | **1.183** | 3.208 | 19,091 | 44.61 | 1.38 |
| `batch16_t16` | `armB_default8` | **471,205.5** | **374,691.2** | **6.51** | 1.371 | **2.091** | **16,067** | **53.03** | **1.13** |
| `batch64_t16` | `armA_wv1` | 625,701.2 | 456,017.8 | 5.06 | 3.642 | 3.824 | 10,235 | 68.55 | 2.06 |
| `batch64_t16` | `armB_default8` | **626,933.9** | **458,160.5** | **4.86** | **2.914** | **3.185** | **9,328** | **75.16** | **1.99** |
| `mixed_t16` | `armA_wv1` | 191,187.9 | **156,152.0** | **13.00** | **1.216** | **2.223** | 18,536 | 20.64 | 1.40 |
| `mixed_t16` | `armB_default8` | **195,175.4** | 150,728.0 | 13.04 | 1.264 | 2.350 | **14,728** | **25.97** | **1.04** |
| `async_c128_long` | `armA_wv1` | 124,799.4 | 109,269.2 | 37.66 | 1.806 | **2.287** | 58,817 | 18.76 | 3.21 |
| `async_c128_long` | `armB_default8` | **157,484.2** | **130,121.5** | **36.48** | **1.643** | 2.514 | **40,144** | **27.65** | **1.71** |

---

## Paired Deltas: `armB_default8` vs `armA_wv1` (Median of 3 Counterbalanced Reps)

| Workload | TPS `bench_s` | Wins | TPS `elapsed_s` | CPU/put | P99 | P99.9 | NVMe Writes | `KiB/write` | `QD_bn` |
| :--- | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `blocking_c128` | +10.46% | 3/3 | +11.11% | -2.38% | -4.05% | -10.75% | -48.23% | +93.91% | -67.31% |
| `batch16_t16` | +2.75% | 2/3 | +1.32% | -2.59% | +25.72% | -34.81% | -15.84% | +18.75% | -18.11% |
| `batch64_t16` | -0.28% | 1/3 | +0.45% | -3.51% | -21.89% | -23.71% | -8.87% | +9.65% | -3.58% |
| `mixed_t16` | +2.09% | 3/3 | +2.19% | +0.97% | +0.48% | -11.15% | -20.03% | +24.84% | -25.61% |
| `async_c128_long` | +26.14% | 3/3 | +21.43% | -4.60% | -8.37% | +1.67% | -31.68% | +46.89% | -44.02% |

---

## `async_c128_long` Per-Rep Breakdown

| Rep | TPS `bench_s` (`A -> B`) | Δ TPS | P99 ms (`A -> B`) | P99.9 ms (`A -> B`) | Δ P99.9 |
| :---: | ---: | ---: | ---: | ---: | ---: |
| rep 0 | 124,073.8 → 156,013.1 | +25.74% | 1.806 → 1.655 | 2.287 → 2.326 | +1.67% |
| rep 1 | 124,799.4 → 157,484.2 | +26.19% | 1.854 → 1.522 | 2.741 → 2.514 | -8.31% |
| rep 2 | 126,351.9 → 159,379.4 | +26.14% | 1.759 → 1.643 | 2.228 → 3.426 | +53.77% |

---

## Follow-up / Next Steps

- PR #765 merged into `main` (`1ed1986ace06c49476cd5a34039b7e56446da298`), promoting `TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS=8` as the default for `worker_durability_enabled && IoUring` worker fsync.
- Track `async_c128` P99.9 tail latency and sustained-duration behavior alongside Issue #763 (Worker CPU Affinity).
