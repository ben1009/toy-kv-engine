# RFC 041 Z3 Paired A/B: PR #952 Per-Lane WAL Admission (`L=2/4 × T=10/12`, 2026-12-29)

**Verdict: Per-lane WAL admission (PR #952, `c01a1549` vs PR #950 `c6a628ef`) delivers modest positive Release TPS gains across all 4 cells (`+0.53%` to `+2.44%`, strongest at `T=12`: `+2.44%` on `l2_t12` and `+1.97%` on `l4_t12`, both `4/4` pairs) and lowers `process_cpu_us_per_op` across all 4 cells (`−0.17%` to `−1.31%`).**
Wait attribution confirms contention shifts from `sequencer_wait` (wall p99 cut from `21.0–31.1 µs` to `0.76–0.94 µs`) to `lane_admission_wait` (`1.06–1.22 µs` mean, `17.2–21.0 µs` p99). `L4` still trails `L2` (`385.7k` vs `407.3k` at `T=10`; `371.4k` vs `397.3k` at `T=12`): diagnostic runs show group-commit batching roughly halved (`ops/sync` `20.11 → 11.41` at `T=10`, `21.62 → 10.78` at `T=12`), increasing syncs/1k ops (`+76.3%` / `+100.5%`), device `bytes/op` (`+22.4%` / `+25.4%`), and `wal_io_worker` CPU (`+54.4%` / `+57.6%`). Single-SSD saturation remains a hypothesis (`96.6%–96.9%` util alone does not establish an NVMe throughput ceiling) to be isolated in a dual-SSD experiment.

## Experimental Setup & Verification Metadata

- **Arm A (baseline, PR #950)**: `c6a628ef4b1b2f231c1e2e032b10c0ff7355e656` (`source_patch_sha256: null`)
  - `A_release` (`--no-default-features`): SHA-256 `439dcc5f7ac49f319f768d78a6f5bd541aedf282a3917f0244a4178c64bebdc6`
  - `A_bench` (`--features bench`): SHA-256 `a2f90b0af9e7a955ed174501a4135bdb2dd837f5f580aaa219f7c9666de8432d`
- **Arm B (candidate, PR #952 merged)**: `c01a154933cd7dba8a4656c34330649312e4101b` (`source_patch_sha256: null`)
  - `B_release` (`--no-default-features`): SHA-256 `a98a16bcb21cda8ce7bd1c84fd37adedf6e7d168ed5fcba430c04b8b39ecf0d6`
  - `B_bench` (`--features bench`): SHA-256 `355406af762dd670db6887c2bf3cb8efa05830fcca726b3206103a9124db32d4`
- **Matrix (40 runs total)**: `L ∈ {2, 4}` × `T ∈ {10, 12}` (`l2_t10`, `l2_t12`, `l4_t10`, `l4_t12`), fixed `W_total = 1024`, `P = 4`, `C = 1024`, 1 KiB values, 1 GiB segment / 2 GiB target SST, `2 s` steady window (`warmup = 0`), `latency-sample-every = 10`, CPUs `0–15`:
  - **Release suite (32 runs)**: 4 counterbalanced rounds per cell (`[A,B]`, `[B,A]`, `[A,B]`, `[B,A]`), uninstrumented `--no-default-features` binaries.
  - **Diagnostic suite (8 runs)**: 1 paired run per cell (`--features bench`, `--wal-cpu-attribution-sample-every 256`, `--mutex-lock-sample-every 64`), excluded from Release throughput scores.
- **Host / Storage / Toolchain**: `z3-highmem-16-highlssd` (`us-east1-b`, `Intel(R) Xeon(R) Platinum 8481C CPU @ 2.70GHz`, 16 vCPUs), kernel `7.0.0-1022-gcp`, `/dev/nvme1n1` (`ext4 rw,noatime`) mounted at `/mnt/test-ssd`, `rustc 1.101.0 (4fe83d837 2026-12-22)` (see [host-metadata.json](host-metadata.json) and [builds.json](builds.json)).
- **Off-repo archive verification**: `lane952.tgz` SHA-256 `807aaaca5011d0c54eee5187ec48b7b666dd48226d1f400115ede2d0f1b4b5d6` (`OK`), [summary.json](summary.json) `complete: true` (`40/40`), [remote-exit.json](remote-exit.json) `failed: false` (`40/40`), all 40 `{result.json, run-metadata.json}` pairs verified (`rc = 0`, exact binary/source SHA and CPU mask checks).

## Release Results (4-Round Means)

All values below are arithmetic means across the 4 paired rounds per cell from [runs.csv](runs.csv). `B>A` counts how many of the 4 rounds showed a higher value for Arm B.

| Cell | TPS (A → B) | TPS Δ% (`B>A`) | CPU/op µs (A → B) | P99 ms (A → B) | P99.9 ms (A → B) | `wal_io_worker` CPU (A → B) | NVMe Write MiB/s / QD / Util (B) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`l2_t10`** | 405,114.6 → **407,280.8** | **+0.53%** (3/4) | 25.76 → 25.72 (−0.17%) | 3.929 → 3.970 (+1.03%) | 4.568 → 4.893 (+7.10%) | 174.63% → 174.22% | 1,430.3 / 2.80 / 92.62% |
| **`l2_t12`** | 387,847.2 → **397,292.3** | **+2.44%** (4/4) | 28.94 → 28.79 (−0.51%) | 3.937 → 3.933 (−0.11%) | 5.500 → 5.174 (−5.93%) | 171.70% → 173.27% | 1,366.1 / 2.49 / 90.42% |
| **`l4_t10`** | 383,631.0 → **385,748.3** | **+0.55%** (3/4) | 29.38 → 29.26 (−0.42%) | 4.272 → 4.406 (+3.13%) | 4.915 → 5.299 (+7.82%) | 269.82% → 268.91% | 1,658.0 / 3.96 / 96.59% |
| **`l4_t12`** | 364,197.9 → **371,354.9** | **+1.97%** (4/4) | 32.70 → 32.27 (−1.31%) | 4.185 → 4.229 (+1.03%) | 5.216 → 5.891 (+12.94%) | 272.11% → 273.06% | 1,601.4 / 3.71 / 96.93% |

### Paired Comparison Notes

- **Throughput & CPU**: Arm B wins `3/4` pairs at `T=10` (`+0.53%` / `+0.55%`) and `4/4` pairs at `T=12` (`+2.44%` / `+1.97%`), while reducing `process_cpu_us_per_op` in every cell (`−0.17%` to `−1.31%`; `B>A` CPU counts: `2/4`, `2/4`, `1/4`, `0/4`).
- **Tail latency**: P99 stays within `−0.11%` to `+3.13%`. P99.9 improves on `l2_t12` (`−5.93%`, `1/4` higher) and rises on `l2_t10` (`+7.10%`, `3/4`), `l4_t10` (`+7.82%`, `4/4`), and `l4_t12` (`+12.94%`, `3/4`).
- **`L4` vs `L2` batching & device comparison (Arm B)**: Even after PR #952, `l4_t10` (`385,748.3` TPS) remains `5.29%` below `l2_t10` (`407,280.8` TPS), and `l4_t12` (`371,354.9` TPS) remains `6.53%` below `l2_t12` (`397,292.3` TPS). Adding lanes halves requests per lane and cuts group-commit efficiency nearly in half:

| Metric (Arm B, PR #952) | `l2_t10` | `l4_t10` | Δ (`L4` vs `L2`) | `l2_t12` | `l4_t12` | Δ (`L4` vs `L2`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Release TPS (mean) | 407,280.8 | 385,748.3 | −5.29% | 397,292.3 | 371,354.9 | −6.53% |
| `ops_per_sync` (diag) | 20.11 | 11.41 | −43.26% | 21.62 | 10.78 | −50.14% |
| `fsync_per_1k_ops` (diag) | 49.72 | 87.64 | +76.28% | 46.25 | 92.74 | +100.50% |
| `frontier_writes` (diag) | 37,951 | 64,584 | +70.18% | 33,884 | 65,028 | +91.91% |
| Device `bytes/op` (Release mean) | 3,682.3 | 4,507.1 | +22.40% | 3,605.6 | 4,521.8 | +25.41% |
| `wal_io_worker` CPU (Release mean) | 174.22% | 268.90% | +54.35% | 173.27% | 273.06% | +57.59% |
| NVMe util (Release mean) | 92.62% | 96.59% | +3.97 pp | 90.42% | 96.92% | +6.51 pp |

  *Attribution note:* `96.59%–96.92%` NVMe utilization alone does not prove the device hit its throughput ceiling. Both single-SSD saturation and higher per-op sync/`FRONTIER`/worker overhead from smaller group-commit batches remain plausible contributors; a dual-SSD `L2/L4 × 1/2 SSD` experiment is needed to separate them.

## Diagnostic Wait Attribution (8 Runs, `dropped = 0`)

Values in nanoseconds from [waits.csv](waits.csv) (`--wal-cpu-attribution-sample-every 256`), reproduced by [analyze_waits.py](analyze_waits.py) from the extracted off-repo archive (`python3 analyze_waits.py <archive-root>`). Arm A does not emit `lane_admission_wait`, so its combined wait equals `sequencer_wait`. For Arm B, `combined` mean and p99 are computed by summing `lane_admission_wait + sequencer_wait` **per completed producer sample** first and then taking the arithmetic mean and nearest-rank 99th percentile (`sorted_vals[ceil(0.99 * N) - 1]`), rather than adding separate p99s.

| Cell | Arm | Completed Samples | `lane` Wall (mean / p99) | `sequencer` Wall (mean / p99) | Combined Wall (mean / p99) | Combined CPU (mean / p99) |
| --- | :---: | ---: | ---: | ---: | ---: | ---: |
| **`l2_t10`** | A | 2,951 | — | 1,382.12 / 20,975 | **1,382.12 / 20,975** | 968.55 / 6,772 |
| **`l2_t10`** | B | 2,987 | 1,164.86 / 20,969 | 508.73 / 761 | **1,673.59 / 21,406** | 1,346.67 / 7,367 |
| **`l2_t12`** | A | 2,757 | — | 1,505.14 / 23,298 | **1,505.14 / 23,298** | 1,055.27 / 6,995 |
| **`l2_t12`** | B | 2,868 | 1,123.04 / 17,901 | 521.79 / 849 | **1,644.83 / 18,332** | 1,358.58 / 7,456 |
| **`l4_t10`** | A | 2,757 | — | 1,687.71 / 26,280 | **1,687.71 / 26,280** | 1,088.14 / 7,351 |
| **`l4_t10`** | B | 2,884 | 1,055.30 / 17,241 | 558.14 / 935 | **1,613.45 / 17,931** | 1,300.33 / 7,661 |
| **`l4_t12`** | A | 2,614 | — | 1,801.01 / 31,078 | **1,801.01 / 31,078** | 1,111.11 / 7,308 |
| **`l4_t12`** | B | 2,744 | 1,217.49 / 17,869 | 574.32 / 921 | **1,791.81 / 18,920** | 1,361.64 / 7,635 |

- **Contention shift**: Moving WAL admission out of the global sequencer onto a per-lane lock cuts `sequencer_wait` mean by `~63%–68%` and p99 from `20.98–31.08 µs` down to `0.76–0.94 µs`.
- **Combined wait trade-off**: Most of that wait shifts into `lane_admission_wait` (`1.06–1.22 µs` mean, `17.24–20.97 µs` p99).
  - On `L2`, combined wall mean increases (`l2_t10`: `1.38 → 1.67 µs`; `l2_t12`: `1.51 → 1.64 µs`).
  - On `L4`, combined wall p99 drops substantially (`l4_t10`: `26.28 → 17.93 µs`; `l4_t12`: `31.08 → 18.92 µs`), while combined wall mean is flat to slightly lower (`1.69 → 1.61 µs` and `1.80 → 1.79 µs`).
  - Combined CPU mean is higher in all 4 cells (`+19.5%` to `+39.0%`), reflecting the extra lock acquisition and wait accounting path.

## Scope & Caveats

- Single NVMe (`/dev/nvme1n1`, `ext4 rw,noatime`) on one Z3 host; multi-SSD scaling is not tested here.
- `2 s` steady-state window per run with no warmup.
- Diagnostic runs (`--features bench`) are excluded from Release performance tables and used solely for `lane_admission_wait` / `sequencer_wait` attribution.
- Archived artifacts in this directory: [analyze_waits.py](analyze_waits.py), [builds.json](builds.json), [host-metadata.json](host-metadata.json), [plan.json](plan.json), [remote-exit.json](remote-exit.json), [run_pr952_ab_z3.py](run_pr952_ab_z3.py), [runs.csv](runs.csv), [summary.json](summary.json), [sweep_summary.json](sweep_summary.json), and [waits.csv](waits.csv).
