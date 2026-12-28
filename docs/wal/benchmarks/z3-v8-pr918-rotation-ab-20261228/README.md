# PR #918 V8 rotation `.seal` optimization on Z3

16 paired diagnostic runs on one `z3-highmem-16-highlssd` host show that
[PR #918](https://github.com/ben1009/toy-kv-engine/pull/918) (`40791853`, S1:
eliminate duplicate `.seal` SHA-256 + S2: incremental `.seal` body encoding and
`index_crc`) cut `1 GiB` rotation gate pauses from **86.374 ms to 49.404 ms
(−42.8%)** and `512 MiB` pauses from **46.721 ms to 30.687 ms (−34.3%)**, with
**zero incremental fallbacks and zero quota pauses** across all 48 rotations.

## Design

- **Arm A (baseline)**: `e4d92115d5241c5151de0faa4e037e62d77db422` + `rot_a.patch`
- **Arm B (PR #918)**: `407918539b46bc79bd690e4f51b204d84e8a1488` + `rot_b.patch`
- **Build**: locked release, `--no-default-features`, diagnostic markers only
  (per-operation timing, synchronous `ROT` stage markers, unconditional `INC`
  line, empty-sample `TAIL` guard, and `digest`/`digested` timing markers;
  Arm A also marks `digest2`/`digested2` inside `take_verified_live_seal`).
  These are diagnostic results only, not uninstrumented Release scores.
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

| Cell | Metric | Arm A (`e4d92115`) | Arm B (`40791853`) | Change (paired wins) |
|---|---|---:|---:|---:|
| `seg1g` (1 GiB / 6 s) | Mean TPS | 275,666.4 | **280,885.7** | +1.89% (3/4) |
| | P99.9 ms | 86.08 | **47.92** | −44.33% (4/4) |
| | P99.99 ms | 95.93 | **60.73** | −36.69% (4/4) |
| | Max mean / worst ms | 98.64 / 107.88 | **64.27 / 73.93** | −34.85% (4/4) |
| | `>50 ms` / started | 8,192 / 6,620,988 | **4,140 / 6,746,339** | −49.46% (3/4) |
| | Peak RSS MiB | 2,051.49 | **2,032.59** | −0.92% (2/4) |
| | Process CPU µs/op | 41.55 | **41.18** | −0.90% (3/4) |
| | Device MiB/s / avg QD | 773.84 / 3.011 | 784.04 / 3.016 | — |
| `seg512m` (512 MiB / 6 s) | Mean TPS | 264,629.6 | **268,979.1** | +1.64% (3/4) |
| | P99.9 ms | 52.23 | **36.49** | −30.14% (4/4) |
| | P99.99 ms | 59.51 | **46.36** | −22.10% (4/4) |
| | Max mean / worst ms | 61.58 / 72.06 | **47.84 / 55.03** | −22.31% (4/4) |
| | `>50 ms` / started | 6,336 / 6,355,938 | **925 / 6,460,532** | −85.40% (4/4) |
| | Peak RSS MiB | 1,318.83 | 1,320.87 | +0.15% (1/4) |
| | Process CPU µs/op | 43.14 | **43.05** | −0.20% (2/4) |
| | Device MiB/s / avg QD | 870.61 / 4.072 | 877.59 / 3.994 | — |

Quantiles are means of per-run quantiles (`P99.99` uses nearest rank). Note:
`runs.csv`'s raw `rotations` column counts every `closed -> open` gate in
stderr (including non-rotation gates); `events.json` and `stages.py` filter
strictly to rotation gates containing `"prepare"`.

## Mean wall time per rotation (ms)

| Interval | `seg1g` A (8) | `seg1g` B (8) | `seg512m` A (16) | `seg512m` B (16) |
|---|---:|---:|---:|---:|
| `closed -> open` | 86.374 | **49.404** (min 41.299) | 46.721 | **30.687** (min 22.109) |
| `closed -> drained` | 0.887 | 0.696 | 0.891 | 1.256 |
| `sync -> synced` | 0.007 | 0.006 | 0.006 | 0.007 |
| `boundary -> done` | 0.192 | 0.189 | 0.181 | 0.238 |
| `prepare -> prepared` | 25.199 | 26.469 | 13.862 | 16.163 |
| `join -> joined` | 0.960 | 2.513 | 1.256 | 2.298 |
| `finish -> finished` | 24.126 | **3.852** (0.005 when tail=0) | 12.498 | **3.630** (0.005 when tail=0) |
| `finished -> prepared` | 0.024 | 20.019 | 0.024 | 10.151 |
| `digest -> digested` | 19.865 | 19.992 | 10.027 | 10.125 |
| `prepared -> manifest1` | 19.971 | **0.083** | 10.130 | **0.080** |
| `manifest1 -> done` | 0.251 | 0.261 | 0.254 | 0.196 |
| `sidecar -> done` | 15.288 | 16.355 | 8.210 | 9.693 |
| `sidecar_done -> manifest2` | 22.285 | **3.122** | 10.741 | **0.891** |
| `digest2 -> digested2` | 19.844 | — | 10.013 | — |
| `manifest2 -> done` | 0.195 | 0.176 | 0.160 | 0.139 |
| `successor -> installed` | 1.708 | 1.680 | 1.910 | 1.680 |
| `create -> created` | 1.198 | 1.170 | 1.345 | 1.140 |
| `switch -> switched` | 0.019 | 0.019 | 0.018 | 0.018 |

The first SHA-256 moved from `prepared -> manifest1` (Arm A) into
`finished -> prepared` (Arm B), so `prepare -> prepared` stayed nearly flat
while the eliminated encode/CRC and duplicate SHA-256 dropped cleanly out of
`finish -> finished` and `sidecar_done -> manifest2`.

## Incremental seal quota and remaining pause budget

- **Incremental hits / fallbacks / quota pauses**:
  - `seg1g` A: 8 / 0 / 0 (`est_mem_max` 55.87 MB, `tail_mean` 717.8 KB, `seal_bytes_mean` 28.74 MB)
  - `seg1g` B: **8 / 0 / 0** (`est_mem_max` 107.64 MB, `tail_mean` 1,228.8 KB, `seal_bytes_mean` 28.94 MB)
  - `seg512m` A: 16 / 0 / 0 (`est_mem_max` 29.92 MB, `tail_mean` 952.3 KB, `seal_bytes_mean` 14.51 MB)
  - `seg512m` B: **16 / 0 / 0** (`est_mem_max` 53.84 MB, `tail_mean` 1,199.6 KB, `seal_bytes_mean` 14.57 MB)
- **Zero-tail floor**: when no unscanned bytes remained before `finish` after
  stopping and joining the background scanner (`tail_bytes = 0`, measured as
  `sealed_end - cursor_before_finish`), Arm B hit `finish = 0.005 ms` and
  `closed -> open = 41.30–42.36 ms` on `seg1g` (all three zero-tail rotations;
  rep 4 had **1** op `>50 ms`) and `22.11–23.93 ms` on `seg512m` (all seven
  zero-tail rotations; rep 4 had **0** ops `>50 ms`). Occasional
  1.4–5.9 MiB residual tails lifted the mean `finish -> finished` interval to
  3.85 / 3.63 ms.
- **Residual `sidecar_done -> manifest2` (3.12 ms / 0.89 ms)**: this interval
  still runs `drop(installed_seal)` after installing the sidecar (freeing ~720k
  `V8SealEntry` records at 1 GiB). It was previously masked by the ~20 ms
  `digest2` call and is a straightforward candidate to move after gate reopen.
- **Dominant remaining intervals on Arm B**:
  1. `digest -> digested` (first SHA-256): **19.99 ms** (`seg1g`) / **10.13 ms** (`seg512m`).
  2. `sidecar -> done` (`.seal` write + fsync): **16.36 ms** (`seg1g`) / **9.69 ms** (`seg512m`).

## Verification and cleanup

Run `python3 stages.py` in this directory to recompute all metrics from
`runs.csv`, `events.json`, and `tails.csv`.

- **Archive**: `rot918-ab-z3-results.tar.gz`, SHA-256
  `8dc4f20d728ea924a5e2e1795a6d784534765df9852761743bc10698be41ff5e`
  (verified locally against remote `.sha256`; raw logs retained outside git).
- **Completeness**: `summary.json` reports `complete: true` (`16/16`),
  `remote-exit.json` reports `failed: false` (`runs_started: 16`), and all 16
  run directories contained non-empty `result.json`, `run-metadata.json`
  (`rc: 0`), and `stderr.log`.
- **Patches & binaries**: recorded in `host-metadata.json` and `builds.json`
  (`rot_a.patch` `6844af3a0b2d…`, `rot_b.patch` `67b177e4d3c5…`). Note that
  `run_rot918_ab_z3.py` wraps `git apply` / `git apply -R` in `try/finally`.
- **Local precheck note**: local NVMe 6 s / 12 s smoke runs (~31–60k TPS) did
  not reach the 1 GiB segment threshold and produced zero rotations; all
  rotation and quota verification occurred directly on Z3.
- **Cost & teardown**: isolated VPC/subnet/firewall audited to allow only
  `tcp:22` from a single `/32`. Terraform ran from apply at `02:07:52 UTC` to
  destroy completion at `02:18:41 UTC` on `2026-12-28` (~10.8 min, modeled
  ~USD 0.30 at USD 1.65/h before rounding/extras; actual billing not checked).
  `terraform destroy` destroyed all 5 managed resources, and fresh `gcloud`
  inventories confirmed zero remaining experiment instances, disks, firewall
  rules, subnets, or networks.
