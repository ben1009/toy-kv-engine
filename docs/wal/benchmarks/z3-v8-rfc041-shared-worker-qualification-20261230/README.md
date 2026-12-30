# RFC 041 Z3 Shared Multi-Lane Worker & H4 Qualification on c4-standard-16-lssd (2026-12-30)

Productionization PR 3 of 3 for shared multi-lane V8 WAL workers (follows #960 and #961).

This report evaluates the merged shared multi-lane worker and opt-in H4 bounded DATA micro-batching / L3 coalescing controls on a single `c4-standard-16-lssd` host with two independent NVMe Local SSDs (`ext4`, `rw,noatime`, distinct `st_dev`). All 62 benchmark runs completed cleanly using one uninstrumented Release binary (`--no-default-features`).

**Recommendation:** Keep production defaults unchanged. Shared workers without H4 (`4L_1W`) improve high-concurrency throughput and worker CPU cleanly, while static H4 (`MIN_TICKETS=6`, `MAX_WAIT_US=100`, `point-target20`, `WORKER_COALESCE_US=200`) delivers large high-concurrency throughput and write-amplification gains at the cost of severe `C=1` and `C=16` latency/throughput regressions (`-52%` and `-40%` TPS vs `2L_2W`). Enabling H4 by default requires an adaptive or queue-depth-gated policy.

## Build & Harness Provenance

- Base commit: `c5b4c90495e38f27280939c426017cef944e4688` (post-#961 `main`)
- Harness-only patch: [`write-perf-lane-dirs.patch`](write-perf-lane-dirs.patch) (4 lines in `kv-engine/src/bin/write-perf.rs` adding `--wal-v8-lane-dirs`; **zero** engine/WAL source changes)
  - Canonical patch SHA-256: `5f9a260bc6ed08ef772e82e3abb42b0e9f9f00c01eb26faf9ce4a46c0fd75f7a`
- Binary: `write-perf` (`cargo build --locked --release --no-default-features --bin write-perf`)
  - Binary SHA-256: `7427172a61ce3e4f70ca4fa8ce34ecbcaeb7a5fbc4da9cbd982e1bcc427ec232`
  - Toolchain: `rustc 1.102.0-nightly (75a3786af 2026-11-30)`
- Archive checksum: `z3-qualification.tgz` SHA-256 `5f012fd9d1129f37b30b2080160dd9d8e771ad130cc49127d904af7a939ab1c6` (62/62 validated locally before teardown)
- Runner: [`run_z3_qualification.py`](run_z3_qualification.py), SSD splitter: [`split_ssds.sh`](split_ssds.sh)

## Environment & Device Baseline

- Host: `c4-standard-16-lssd` (16 vCPUs, kernel `7.0.0-1022-gcp`, `ext4 rw,noatime`)
- Dual independent NVMe Local SSDs (lanes striped round-robin: even lanes on `ssd0`, odd lanes on `ssd1`):
  - `ssd0` (`/dev/nvme0n1`, `st_dev=66309`): `fio` `bs=16k numjobs=4 direct=1 fdatasync=1 sync` -> `185.97 MiB/s`, `11,901.8 IOPS`, write clat mean `98.27 µs` (p99 `350.21 µs`), `fdatasync` mean `236.68 µs` (p99 `432.13 µs`)
  - `ssd1` (`/dev/nvme1n1`, `st_dev=66310`): `184.52 MiB/s`, `11,809.2 IOPS`, write clat mean `95.96 µs` (p99 `346.11 µs`), `fdatasync` mean `241.59 µs` (p99 `432.13 µs`)
- Note on hardware/environment scope vs earlier reports (#958/#959): this `c4-standard-16-lssd` capture in `us-central1-a` exhibited higher `fdatasync` latency (`236.68 / 241.59 µs` mean vs prior captures), so absolute throughput is ~215k TPS instead of ~415k TPS. Results cannot be directly compared cross-host against earlier ~415k TPS runs; all comparisons below are strictly same-host counterbalanced pairs.
- Sampling methodology (estimated per-op rates): `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are **estimates** computed by dividing each mid-run `/proc` + `/proc/diskstats` sampling-window rate (`sample_dt_s ≈ 1.0 s` inside `2 s` runs, `≈ 2.5 s` inside `4 s` sustained runs) by the full-run `ops_per_sec` reported by `write-perf`. Runs used `--warmup-secs 0` (no warmup window), so mid-window instantaneous rates and full-run averages are not strictly identical.
- Common workload flags: `--bench wal_async_point --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --value-size 1024 --tokio-threads 10 --warmup-secs 0`, `W_total=1024` (`512`/lane for 2L, `256`/lane for 4L), `P_total=4`, `v8_header_flags=3` (`PACKED_DATA | MULTI_LANE`), `v8_data_backend="worker"`.
- Sustained suite note: `--pitr-max-segment-bytes` is bounded to `1 GiB` (`1073741824` bytes) and multi-lane V8 rotation/flush/compaction remain gated on M2 (`lsm_storage.rs:23195, 25165`). At `~1,735 B/op` WAL advance, `2L_2W` fills a 1 GiB lane segment in `< 3 s`, so `c1024_sustained` compares `4L_2W` vs `4L_2W_H4` over `4 s` (3 counterbalanced rounds, `~716 MiB/lane` headroom inside 1 GiB).

## Arms

| Arm | Label | Lanes | Workers | `W/lane` | H4 (`MIN_TICKETS / MAX_WAIT_US / COALESCING / WORKER_COALESCE_US`) |
| --- | --- | ---: | ---: | ---: | --- |
| A | `2L_2W` | 2 | 2 | 512 | off |
| B | `4L_4W` | 4 | 4 | 256 | off |
| C | `4L_2W` | 4 | 2 | 256 | off |
| D | `4L_2W_H4` | 4 | 2 | 256 | `6 / 100 / point-target20 / 200` |
| E | `4L_1W` | 4 | 1 | 256 | off |
| F | `4L_1W_H4` | 4 | 1 | 256 | `6 / 100 / point-target20 / 200` |

## Results Summary (Means Across Rounds; Median for TPS)

> `Worker CPU (µs/op)`, `B/op`, and `IOPS/op` are mid-run window rates divided by full-run `ops_per_sec` (estimated, `--warmup-secs 0`).

### `c1024_steady` (`C=1024`, `2 s`, `latency_sample_every=10`, 4 rounds)

| Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `2L_2W` | 4 | 180,837.7 | 181,287.7 | 32.040 | 4.5270 | 5.830 | 8.805 | 10.358 | 3,864.9 | 0.3807 | 373.8 | 92.0 / 93.0 |
| `4L_4W` | 4 | 146,664.0 | 146,837.5 | 36.867 | 6.7305 | 7.178 | 11.825 | 12.727 | 4,790.5 | 0.5316 | 312.3 | 95.8 / 94.8 |
| `4L_2W` | 4 | 154,613.8 | 154,738.4 | 33.606 | 4.8003 | 6.860 | 11.591 | 12.589 | 4,544.4 | 0.4689 | 326.7 | 93.5 / 93.5 |
| `4L_2W_H4` | 4 | 215,004.4 | 214,987.2 | 30.747 | 4.3873 | 4.859 | 9.939 | 11.228 | 3,265.2 | 0.1950 | 436.1 | 84.5 / 83.3 |
| `4L_1W` | 4 | 191,254.7 | 190,850.2 | 30.349 | 2.8491 | 5.444 | 10.298 | 14.610 | 3,647.1 | 0.2274 | 392.3 | 85.7 / 84.8 |
| `4L_1W_H4` | 4 | 213,373.6 | 220,888.4 | 28.922 | 2.7865 | 4.789 | 15.777 | 29.368 | 3,249.1 | 0.1370 | 445.5 | 79.8 / 76.9 |

Note: `4L_1W_H4` round 3 (`c1024_steady_4l_1w_h4_r3_F`) had a single tail-latency outlier (`189,115 TPS`, `P99=33.52 ms`); rounds 1, 2, and 4 were `221,170 / 222,603 / 220,606 TPS` with `P99=9.72 / 10.64 / 9.22 ms`.

### `c1_latency` (`C=1`, `2 s`, `latency_sample_every=1`, 4 rounds)

| Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `2L_2W` | 4 | 5,782.6 | 6,005.4 | 75.418 | 40.9418 | 0.148 | 0.426 | 3.765 | 16,394.3 | 2.0894 | 39.7 | 18.4 / 25.1 |
| `4L_2W` | 4 | 6,138.8 | 6,152.4 | 72.960 | 41.8384 | 0.148 | 0.546 | 0.933 | 17,155.6 | 2.1641 | 40.5 | 21.0 / 17.5 |
| `4L_2W_H4` | 4 | 2,936.1 | 2,965.5 | 76.386 | 44.8424 | 0.324 | 0.741 | 1.443 | 16,854.5 | 2.1344 | 34.6 | 11.4 / 8.6 |
| `4L_1W_H4` | 4 | 2,930.9 | 2,919.9 | 82.366 | 49.9187 | 0.321 | 0.768 | 1.299 | 16,703.3 | 2.1117 | 34.6 | 12.2 / 11.1 |

### `c16_latency` (`C=16`, `2 s`, `latency_sample_every=1`, 4 rounds)

| Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `2L_2W` | 4 | 70,197.7 | 70,550.8 | 31.367 | 13.0356 | 0.197 | 0.673 | 1.212 | 6,891.9 | 0.8222 | 158.5 | 56.2 / 61.4 |
| `4L_2W` | 4 | 68,048.2 | 68,119.4 | 34.153 | 14.6153 | 0.199 | 0.814 | 1.817 | 8,656.4 | 1.0718 | 155.5 | 63.9 / 61.5 |
| `4L_2W_H4` | 4 | 41,961.4 | 41,852.0 | 29.050 | 13.3061 | 0.358 | 0.797 | 1.349 | 5,346.3 | 0.5090 | 107.5 | 27.1 / 25.1 |
| `4L_1W_H4` | 4 | 43,251.0 | 43,175.4 | 25.413 | 10.6766 | 0.355 | 0.767 | 1.274 | 5,304.4 | 0.5017 | 109.4 | 23.7 / 28.6 |

### `c1024_sustained` (`C=1024`, `4 s`, `latency_sample_every=10`, 3 rounds)

| Label | N | TPS (mean) | TPS (med) | Proc CPU (µs/op) | Worker CPU (µs/op) | P50 (ms) | P99 (ms) | P99.9 (ms) | B/op | IOPS/op | RSS (MiB) | SSD0 / SSD1 util % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `4L_2W` | 3 | 149,584.1 | 150,853.5 | 34.085 | 4.8847 | 7.000 | 13.798 | 20.695 | 4,588.6 | 0.4856 | 606.2 | 95.0 / 94.4 |
| `4L_2W_H4` | 3 | 213,982.5 | 214,559.4 | 30.584 | 4.3980 | 4.923 | 10.078 | 11.317 | 3,267.8 | 0.1985 | 846.4 | 83.2 / 82.8 |

## Paired Median Deltas (Candidate vs Baseline)

| Suite | Comparison | TPS (wins) | Proc CPU | Worker CPU | B/op | IOPS/op | P99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `c1024_steady` | `4L_2W` vs `2L_2W` | `-14.42%` (0/4) | `+4.78%` | `+5.87%` | `+17.27%` | `+23.77%` | `+36.09%` |
| `c1024_steady` | `4L_2W_H4` vs `2L_2W` | `+18.59%` (4/4) | `-4.37%` | `-3.18%` | `-15.41%` | `-49.12%` | `+18.43%` |
| `c1024_steady` | `4L_2W_H4` vs `4L_2W` | `+38.95%` (4/4) | `-8.99%` | `-8.93%` | `-28.05%` | `-58.27%` | `-16.04%` |
| `c1024_steady` | `4L_2W_H4` vs `4L_4W` | `+46.49%` (4/4) | `-16.90%` | `-34.56%` | `-31.74%` | `-63.05%` | `-16.91%` |
| `c1024_steady` | `4L_1W` vs `2L_2W` | `+5.92%` (4/4) | `-5.10%` | `-37.10%` | `-5.98%` | `-40.57%` | `+22.64%` |
| `c1024_steady` | `4L_1W_H4` vs `2L_2W` | `+21.84%` (4/4) | `-9.72%` | `-40.58%` | `-17.91%` | `-64.48%` | `+21.20%` |
| `c1024_steady` | `4L_1W_H4` vs `4L_1W` | `+14.47%` (4/4) | `-4.34%` | `-4.36%` | `-12.09%` | `-39.38%` | `-3.63%` |
| `c1024_steady` | `4L_1W_H4` vs `4L_2W_H4` | `+2.74%` (3/4) | `-5.62%` | `-38.18%` | `-2.77%` | `-31.22%` | `+1.39%` |
| `c1_latency` | `4L_2W` vs `2L_2W` | `+2.01%` (2/4) | `-2.08%` | `+6.58%` | `+1.27%` | `+0.48%` | `+44.17%` |
| `c1_latency` | `4L_2W_H4` vs `2L_2W` | `-52.02%` (0/4) | `-1.05%` | `+12.25%` | `-0.82%` | `-0.88%` | `+88.81%` |
| `c1_latency` | `4L_2W_H4` vs `4L_2W` | `-52.20%` (0/4) | `+6.27%` | `+8.28%` | `-1.20%` | `-0.68%` | `+38.57%` |
| `c1_latency` | `4L_1W_H4` vs `2L_2W` | `-51.23%` (0/4) | `+7.21%` | `+22.40%` | `-1.71%` | `-2.40%` | `+58.98%` |
| `c16_latency` | `4L_2W` vs `2L_2W` | `-4.29%` (1/4) | `+9.01%` | `+12.17%` | `+26.34%` | `+31.25%` | `+24.13%` |
| `c16_latency` | `4L_2W_H4` vs `2L_2W` | `-40.34%` (0/4) | `-7.48%` | `+2.09%` | `-22.47%` | `-38.34%` | `+23.12%` |
| `c16_latency` | `4L_2W_H4` vs `4L_2W` | `-37.67%` (0/4) | `-14.48%` | `-9.30%` | `-38.51%` | `-52.60%` | `-7.02%` |
| `c16_latency` | `4L_1W_H4` vs `2L_2W` | `-38.85%` (0/4) | `-18.79%` | `-18.10%` | `-23.27%` | `-38.86%` | `+15.97%` |
| `c1024_sustained` | `4L_2W_H4` vs `4L_2W` | `+42.32%` (3/3) | `-10.09%` | `-10.36%` | `-29.26%` | `-59.50%` | `-17.42%` |

## Key Conclusions

1. **Shared workers deliver real CPU and IOPS efficiency.** At `C=1024`, `4L_1W` without H4 beats `2L_2W` (`+5.92%` TPS, 4/4; `-37.10%` worker CPU; `-40.57%` IOPS/op), and `4L_2W_H4` beats `4L_4W` (`+46.49%` TPS, 4/4; `-34.56%` worker CPU; `-63.05%` IOPS/op).
2. **Static H4 is strictly a high-concurrency optimization.** At `C=1024` (both `2 s` steady and `4 s` sustained), H4 cuts write amplification by `28–29%` and IOPS/op by `58–60%`, raising `4L_2W` throughput by `+39%` to `+42%` and beating `2L_2W` by `+18.59%` (`4L_1W_H4`: `+21.84%`). At `C=1` and `C=16`, however, the fixed `100 µs` placement hold + `200 µs` worker coalesce inflates median latency from `0.148 ms -> 0.324 ms` (`C=1`) and `0.197 ms -> 0.358 ms` (`C=16`), dropping TPS by `52%` and `40%`.
3. **Production defaults remain unchanged.** Both `TOYKV_WAL_V8_WORKERS` and H4 controls remain opt-in. Any future default promotion of H4 should gate holding on active queue depth / concurrency so `C=1` and `C=16` stay unaffected.
4. **M2 prerequisite.** Multi-lane V8 segment rotation, flush, and compaction remain gated on M2 (`kv-engine/src/lsm_storage.rs:23195, 25165`).
