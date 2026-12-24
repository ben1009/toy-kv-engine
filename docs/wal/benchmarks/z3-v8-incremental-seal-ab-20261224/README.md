# Z3 Single-SSD A/B Verification: Background Incremental V8 Seal (PR #844)

Date: 2026-12-24
Same-host counterbalanced A/B on a single GCP Z3 NVMe Local SSD (`512 MiB` PITR V8 segments, `512 MiB` target SST size, `10s` steady-state measurement window after `2s` warmup, single pinned clean checkout, zero source patches).

- **Source commit**: `19ff48ed591380a30d2f2245e4be2a649c623202` (merged PR #844)
- **Arm A (OFF)**: `TOYKV_PITR_V8_INCREMENTAL_SEAL=0`
- **Arm B (ON)**: zero-env (default production configuration)

## Executive Summary

Background incremental V8 seal building (`v8-inc-seal`) **eliminated multi-second `v8_seal_prepare` stalls**, cutting per-rotation `seal_prepare_full_ms` by **98–99%** (`2.1 s → 15.6–24.8 ms` on `1 KiB`, `2.7 s → 48.9–64.0 ms` on `256 B`) with **100% hit rate, 0 quota pauses, and 0 fallbacks**:

| Cell (`512 MiB` Segment) | Arm | `seal_prepare_full_ms` | `seal_total_full_ms` | Background Scanned | Rotation Tail | Quota Pauses |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `C512 / 1 KiB` | A (OFF, 3 rot) | 2,052.4–2,154.6 | 2,081.6–2,185.9 | 0 B | 509.6–512.0 MiB | 0 |
| `C512 / 1 KiB` | B (ON, 2 rot) | **15.6–24.8** | **44.7–53.1** | **511.99 MiB (100.00%)** | **0 B** | **0** |
| `C512 / 256 B` | A (OFF, 2 rot) | 2,723.5–2,772.4 | 2,789.9–2,842.9 | 0 B | 511.1–512.0 MiB | 0 |
| `C512 / 256 B` | B (ON, 2 rot) | **48.9–64.0** | **111.9–132.8** | **510.87–511.99 MiB (99.94–100.00%)** | **0–316.0 KiB** | **0** |

### Formal Throughput & Latency (12 runs, `--no-default-features`, 3 interleaved counterbalanced reps)

| Cell | Arm | Mean TPS | Reps (TPS) | Delta | Mean P99 (ms) | Mean P99.9 (ms) | Mean Max (ms) | Mean NVMe BW (MiB/s) | Mean Peak RSS (MiB) |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `C512 / 1 KiB` | A (OFF) | 71,977.6 | 71,442 / 72,572 / 71,919 | — | 3.495 | 4,189.0 | 4,307.6 | 249.1 | 2,204.3 |
| `C512 / 1 KiB` | B (ON) | **92,267.8** | 93,560 / 91,187 / 92,057 | **+28.2% (3/3)** | 3.950 | 2,181.0 | 6,097.0 | **400.6** | 4,126.5 |
| `C512 / 256 B` | A (OFF) | 125,393.6 | 127,655 / 126,743 / 121,782 | — | 3.471 | 4.731 | 4,100.7 | 171.6 | 2,325.1 |
| `C512 / 256 B` | B (ON) | **201,066.0** | 198,876 / 202,300 / 202,022 | **+60.3% (3/3)** | 3.707 | 5.325 | **1,498.6** | **263.1** | 2,959.4 |

### Key Observation: Next Bottleneck Is Clearly RFS3 (Archive Decoupling)

- On `C512 / 1 KiB` Arm B, `seal_prepare_full_ms` dropped from **`~2.1 s` to `15.6–24.8 ms`**, yet `Max` latency increased from **`4,307.6 ms` → `6,097.0 ms`** and peak RSS rose from **`2,204 MiB` → `4,126 MiB`**.
- `rotation_events.csv` shows `archive_clipped_ms` takes **at least `3.13–3.48 s` (`1 KiB`)** and **`3.91–4.50 s` (`256 B`)** per segment inside the 10-second measurement window (window-clipped lower bounds, not full unclipped archive durations). With the 2.1 s `seal_prepare` pause removed, writers fill successor segments faster than PITR archiving drains completed segments, shifting the tail stall to the serialized archive pipeline.
- This directly confirms **RFS3 (decoupling Archive from Rotation)** as the next optimization step.

## Environment & Methodology

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`), 16 vCPUs (`Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`), ~125.8 GiB RAM.
- **Storage**: Single NVMe Local SSD `/dev/nvme1n1` (`ext4`, `rw,noatime`) mounted at `/mnt/test-ssd` (reconfigured from default 2-disk RAID0 before cloning/building).
- **Toolchain**: repo-pinned `nightly-2026-12-01` (`1.102.0-nightly (75a3786af 2026-11-30)`).
- **Common `write-perf` arguments**:
  `--bench wal_async_point --threads 512 --value-size <V> --pitr --pitr-format v8 --wal --wal-io-mode parallel --compaction none --memtable-limit 8 --tokio-threads 8 --pitr-max-segment-bytes 536870912 --target-sst-size 536870912 --timed-steady --warmup-secs 2 --measurement-secs 10 --latency-sample-every 10 --output json`
- **Accounting notes**:
  - `cpu_us_per_op` is blank in `runs.csv` because this `--timed-steady` build mode did not emit that field.
  - `v8_inc_seal_cpu_pct` reported `0.0%` in the `/proc/<pid>/task` snapshot solely because the per-segment `v8-inc-seal` thread exits and respawns across rotations between the two snapshot timestamps (`t0+3s` and `t0+10.5s`); this does **not** prove zero CPU overhead from incremental scanning.
  - `archive_clipped_ms` is clipped to the 10-second measurement window and is therefore a lower bound on full archive duration for events spanning the window boundary.
  - Per-segment WAL SQE counter deltas are omitted whenever `rotation_event_count > 0` because counters reset on segment rotation.

## Full Run Matrix (12 Formal + 4 Diagnostic, Counterbalanced)

| Run ID | Suite | Arm | Value | TPS | P99 (ms) | P99.9 (ms) | Max (ms) | Drain (ms) | NVMe BW (MiB/s) | Peak RSS (MiB) | `rot_ev` | `seal_prep` (ms) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `formal_c512_1k_512m_a_r1` | formal | A | 1024 B | 71,442.2 | 3.666 | 4,241.9 | 4,251.7 | — | — | — | — | — |
| `formal_c512_1k_512m_b_r1` | formal | B | 1024 B | 93,559.8 | 4.073 | 2,088.2 | 6,152.7 | — | — | — | — | — |
| `formal_c512_256b_512m_a_r1` | formal | A | 256 B | 127,654.9 | 3.392 | 4.678 | 4,178.1 | — | — | — | — | — |
| `formal_c512_256b_512m_b_r1` | formal | B | 256 B | 198,875.8 | 3.680 | 5.555 | 1,555.1 | — | — | — | — | — |
| `formal_c512_1k_512m_b_r2` | formal | B | 1024 B | 91,187.1 | 3.904 | 2,232.1 | 6,141.4 | — | — | — | — | — |
| `formal_c512_1k_512m_a_r2` | formal | A | 1024 B | 72,572.1 | 3.368 | 4,245.7 | 4,375.6 | — | — | — | — | — |
| `formal_c512_256b_512m_b_r2` | formal | B | 256 B | 202,299.8 | 3.732 | 5.741 | 1,336.8 | — | — | — | — | — |
| `formal_c512_256b_512m_a_r2` | formal | A | 256 B | 126,743.4 | 3.492 | 4.631 | 4,146.1 | — | — | — | — | — |
| `formal_c512_1k_512m_a_r3` | formal | A | 1024 B | 71,918.5 | 3.450 | 4,079.3 | 4,295.4 | — | — | — | — | — |
| `formal_c512_1k_512m_b_r3` | formal | B | 1024 B | 92,056.6 | 3.874 | 2,222.7 | 5,996.8 | — | — | — | — | — |
| `formal_c512_256b_512m_a_r3` | formal | A | 256 B | 121,782.4 | 3.528 | 4.885 | 3,978.0 | — | — | — | — | — |
| `formal_c512_256b_512m_b_r3` | formal | B | 256 B | 202,022.4 | 3.708 | 4.681 | 1,603.9 | — | — | — | — | — |
| `diag_c512_1k_512m_a_r1` | diag | A | 1024 B | 72,620.8 | 3.501 | 4,098.4 | 4,118.4 | 1,297.3 | 246.5 | 1,980.7 | 3 | 2,894.4 |
| `diag_c512_1k_512m_b_r1` | diag | B | 1024 B | 93,761.4 | 3.985 | 2,215.0 | 5,901.4 | 4,201.3 | 398.6 | 3,804.0 | 2 | **40.4** |
| `diag_c512_256b_512m_b_r1` | diag | B | 256 B | 189,140.8 | 3.382 | 5.473 | 1,561.1 | 543.8 | 264.3 | 2,003.4 | 2 | **112.9** |
| `diag_c512_256b_512m_a_r1` | diag | A | 256 B | 115,152.6 | 3.214 | 5.598 | 3,903.7 | 1,271.5 | 174.6 | 1,620.0 | 2 | 4,294.1 |

Complete per-run metrics (`drain_elapsed_ms`, `dev_bw_mib_s`, `peak_rss_mib`, phase breakdowns) are recorded in [`runs.csv`](runs.csv); per-rotation timelines are recorded in [`rotation_events.csv`](rotation_events.csv).

## Artifact Verification & GCP Cleanup

- **Local archive**: `rfs2-ab-z3-results.tar.gz`, SHA-256:
  `448e0214df601b48565862a99c285dc5a653a5e3f6f60db7936d8574e45867c1`
- **Completeness check**: `sha256sum -c` passed; `summary.json` reports `complete: true` (`16/16`); `remote-exit.json` reports `failed: false` (`runs_started: 16`); all 16 runs have valid paired `result.json` + `run-metadata.json` with `rc: 0`.
- **GCP teardown**: `terraform destroy` destroyed all 5 resources (VM, lifetime anchor, `/32` SSH firewall rule, subnet, isolated VPC) after local verification passed. All 6 `gcloud` list checks (`instances`, `disks`, `firewall-rules`, `networks`, `subnets`, `routes`) returned `[]`.
