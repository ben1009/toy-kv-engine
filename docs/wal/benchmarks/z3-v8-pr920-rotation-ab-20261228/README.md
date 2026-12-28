# PR #920 V8 rotation S3 parallel staging & deferred drop on Z3

16 paired diagnostic runs on one `z3-highmem-16-highlssd` host show that
[PR #920](https://github.com/ben1009/toy-kv-engine/pull/920) (`11756c7f`, S3:
overlap `.seal` `SHA-256` with `StagedPitrFile` staging + defer
`V8Seal`/`Vec<u8>` drop past commit-gate reopen) cut `1 GiB` rotation gate
pauses from **43.154 ms to 25.078 ms (−41.89%, 4/4)** and `512 MiB` pauses from
**25.965 ms to 16.406 ms (−36.81%, 4/4)**, **eliminating all `>50 ms` slow ops
on `seg1g` (877 → 0)** with **zero incremental fallbacks and zero quota
pauses** across all 48 rotations.

## Design

- **Arm A (baseline)**: `5c32217b85008084280995c984ca6f4a8f6f1f7f` (PR #918 +
  PR #919) + `rot_a.patch`
- **Arm B (PR #920 / S3)**: `11756c7f715650279219ce7149a442f5c3141d74` +
  `rot_b.patch`
- **Build**: locked release, `--no-default-features`, diagnostic markers only
  (per-operation timing, synchronous `ROT` stage markers, unconditional `INC`
  line, empty-sample `TAIL` guard, and `digest`/`digested` timing markers;
  Arm B adds `sha_done` after `Sha256::digest` and `stage`/`staged` inside the
  `std::thread::scope` staging closure). These are diagnostic results only, not
  uninstrumented Release scores.
- **Host & storage**: one `z3-highmem-16-highlssd` (`Intel(R) Xeon(R) Platinum
  8481C CPU @ 2.70GHz`, kernel `7.0.0-1022-gcp`), pinned to CPUs 0–15, single
  local NVMe (`/dev/nvme1n1`, `ext4 rw,noatime`).
- **Matrix**: 2 cells × 4 interleaved repetitions (`ab`, `ba`, `ab`, `ba`, 16
  runs total), `wal_async_point`, V8 parallel, `hard_link` archive transfer,
  `C1024 W512 P4 T12`, 1 KiB values, `--latency-sample-every 1`, 0 s warmup,
  6 s measurement:
  - `seg1g`: 1 GiB segment limit (2 rotations/run, 8 rotations/arm)
  - `seg512m`: 512 MiB segment limit (4 rotations/run, 16 rotations/arm)

## End-to-end results

| Cell | Metric | Arm A (`5c32217b`) | Arm B (`11756c7f`) | Change (paired wins) |
|---|---|---:|---:|---:|
| `seg1g` (1 GiB / 6 s) | Mean TPS | 277,982.7 | **280,126.8** | +0.77% (2/4) |
| | P99 ms | 6.406 | **6.337** | −1.08% (2/4) |
| | P99.9 ms | 45.039 | **29.659** | −34.15% (4/4) |
| | P99.99 ms | 50.069 | **35.601** | −28.90% (4/4) |
| | Max mean / worst ms | 52.375 / 53.126 | **37.660 / 38.652** | −28.10% (4/4) |
| | `>50 ms` / started | 877 / 6,676,786 | **0 / 6,727,718** | −100.00% (4/4) |
| | `closed -> open` mean ms | 43.154 | **25.078** | −41.89% (4/4) |
| | Peak RSS MiB | 2,051.50 | 2,069.28 | +0.87% (1/4) |
| | Process CPU µs/op | 41.742 | **41.536** | −0.49% (2/4) |
| | Device MiB/s / avg QD | 777.53 / 2.841 | 781.61 / 2.896 | — |
| `seg512m` (512 MiB / 6 s) | Mean TPS | 270,290.7 | **270,422.1** | +0.05% (3/4) |
| | P99 ms | 6.655 | 6.711 | +0.84% (1/4) |
| | P99.9 ms | 30.003 | **21.485** | −28.39% (4/4) |
| | P99.99 ms | 39.489 | **26.286** | −33.43% (4/4) |
| | Max mean / worst ms | 42.039 / 46.233 | **27.996 / 36.235** | −33.40% (4/4) |
| | `>50 ms` / started | 0 / 6,492,015 | 0 / 6,495,074 | +0.00% (0/4) |
| | `closed -> open` mean ms | 25.965 | **16.406** | −36.81% (4/4) |
| | Peak RSS MiB | 1,329.95 | 1,357.82 | +2.10% (1/4) |
| | Process CPU µs/op | 43.036 | 43.347 | +0.72% (1/4) |
| | Device MiB/s / avg QD | 873.50 / 3.740 | 868.24 / 3.849 | — |

Quantiles are means of per-run quantiles (`P99.99` uses nearest rank). Both
`run_rot920_ab_z3.py` and `stages.py` filter rotation gates strictly on
`"prepare" in g`.

## Mean wall time per rotation (ms)

| Interval | `seg1g` A (8) | `seg1g` B (8) | `seg512m` A (16) | `seg512m` B (16) |
|---|---:|---:|---:|---:|
| `closed -> open` | 43.154 (min 41.265) | **25.078 (min 24.098)** | 25.965 (min 21.883) | **16.406 (min 13.999)** |
| `closed -> drained` | 1.073 | 0.878 | 1.079 | 0.827 |
| `sync -> synced` | 0.007 | 0.006 | 0.006 | 0.005 |
| `boundary -> done` | 0.229 | 0.273 | 0.256 | 0.218 |
| `prepare -> prepared` | 20.733 | 21.186 | 13.333 | 12.420 |
| `join -> joined` | 0.419 | 0.314 | 0.899 | 1.234 |
| `finish -> finished` | 0.274 | 0.427 | 2.082 | 0.706 |
| `finished -> digest` | 0.012 | 0.015 | 0.015 | 0.013 |
| `digest -> digested` | 19.929 | 20.326 | 10.246 | 10.376 |
| ↳ `digest -> sha_done` (B) | — | 20.315 | — | 10.365 |
| ↳ `stage -> staged` (B, overlapped) | — | 15.762 | — | 7.632 |
| `digested -> prepared` | 0.013 | 0.008 | 0.012 | 0.009 |
| `prepared -> manifest1` | 0.080 | 0.095 | 0.081 | 0.080 |
| `manifest1 -> done` | 0.225 | 0.178 | 0.211 | 0.218 |
| `sidecar -> done` | 15.201 | **0.293** | 7.742 | **0.354** |
| `sidecar_done -> manifest2` | 2.924 | **0.020** | 0.884 | **0.019** |
| `manifest2 -> done` | 0.345 | 0.134 | 0.162 | 0.158 |
| `successor -> installed` | 1.965 | 1.662 | 1.872 | 1.767 |
| `create -> created` | 1.465 | 1.171 | 1.302 | 1.240 |
| `switch -> switched` | 0.020 | 0.018 | 0.019 | 0.018 |
| `installed -> open` | 0.011 | 0.011 | 0.012 | 0.011 |

## Overlap proof and incremental seal quota

- **Full staging overlap on Arm B**:
  - `seg1g`: **8/8** rotations finished `StagedPitrFile::stage_if_missing`
    (`15.762 ms` mean) before `Sha256::digest` (`20.315 ms` mean);
    `sha_done - staged` mean **+4.478 ms** (min `+0.047 ms`, max `+6.034 ms`),
    thread spawn latency mean `0.075 ms`.
  - `seg512m`: **16/16** rotations finished staging (`7.632 ms` mean) before
    `Sha256::digest` (`10.365 ms` mean); `sha_done - staged` mean **+2.656 ms**
    (min `+0.597 ms`, max `+5.528 ms`), thread spawn latency mean `0.077 ms`.
- **Gate savings breakdown**:
  - `sidecar -> done` dropped from **15.201 → 0.293 ms (−14.908 ms)** on
    `seg1g` and **7.742 → 0.354 ms (−7.388 ms)** on `seg512m` (only
    `wal.sync_all`, `RENAME_NOREPLACE`, and `parent_file.sync_all` remain
    inside the gate).
  - `sidecar_done -> manifest2` dropped from **2.924 → 0.020 ms (−2.904 ms)**
    on `seg1g` and **0.884 → 0.019 ms (−0.865 ms)** on `seg512m` after moving
    `drop(V8Seal + Vec<u8>)` past `resume_commit_admission()`.
- **Incremental hits / fallbacks / quota pauses**:
  - `seg1g` A: **8 / 0 / 0** (`est_mem_max` 115.12 MB, `tail_mean` 41.0 KB,
    `seal_bytes_mean` 28.80 MB)
  - `seg1g` B: **8 / 0 / 0** (`est_mem_max` 107.64 MB, `tail_mean` 92.7 KB,
    `seal_bytes_mean` 28.81 MB)
  - `seg512m` A: **16 / 0 / 0** (`est_mem_max` 59.55 MB, `tail_mean` 694.0 KB,
    `seal_bytes_mean` 14.57 MB)
  - `seg512m` B: **16 / 0 / 0** (`est_mem_max` 57.44 MB, `tail_mean` 208.1 KB,
    `seal_bytes_mean` 14.54 MB)
- **Dominant remaining interval on Arm B**: `digest -> sha_done` (single-core
  SHA-NI SHA-256 over the full `.seal` file): **20.315 ms** (`seg1g`) /
  **10.365 ms** (`seg512m`), accounting for ~81% (`seg1g`) / ~63% (`seg512m`)
  of the remaining `closed -> open` gate pause.

## Verification and cleanup

Run `python3 stages.py` in this directory to recompute all metrics from
`runs.csv`, `events.json`, and `tails.csv`.

- **Archive**: `rot920-ab-z3-results.tar.gz`, SHA-256
  `03c47a3c470297c8966672a05359a584500d3534f2179da1a591cdd728019d6e`
  (verified locally against remote `.sha256`; raw logs retained outside git).
- **Completeness**: `summary.json` reports `complete: true` (`16/16`),
  `remote-exit.json` reports `failed: false` (`runs_started: 16`), and all 16
  run directories contained non-empty `result.json`, `run-metadata.json`
  (`rc: 0`), and `stderr.log`, with `effective_cpus = [0..15]` and
  `v8_header_flags = 1`.
- **Patches & binaries**: recorded in `host-metadata.json` and `builds.json`
  (`rot_a.patch` `67b177e4d3c5…`, `rot_b.patch` `1ee0983b1f4f…`).
  `run_rot920_ab_z3.py` wraps `git apply` / `git apply -R` in `try/finally`.
- **Cost & teardown**: isolated VPC/subnet/firewall audited to allow only
  `tcp:22` from a single `/32`. Terraform ran from apply at `03:21:18 UTC` to
  destroy completion at `03:32:13 UTC` on `2026-12-28` (~10.9 min, modeled
  ~USD 0.30 at USD 1.65/h before rounding/extras; actual billing not checked).
  `terraform destroy` destroyed all 5 managed resources, and fresh `gcloud`
  inventories confirmed zero remaining experiment instances, disks, firewall
  rules, subnets, or networks.
