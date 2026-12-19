# RFC 039 / #763 — V8 Fix B Mixed Fairness and Tail-Latency Validation (Z3 1 SSD)

Follow-up validation to [rfc-039-i763-fix-b-z3-20261219](../rfc-039-i763-fix-b-z3-20261219/README.md),
comparing **Fix A** (`44e48e00e139297dc9574ebe431afdf6182f8b46`) against merged
**Fix A + B** (`e280b76430523db4d81b9246336b2fbcf8c30bb2`) across **120 counterbalanced formal Release runs**
on one `z3-highmem-16-highlssd` (`us-east1-b`, single clean `ext4` `/dev/nvme1n1`, PITR V8 Parallel,
Native Async, Direct Tokio, 1,024-byte values, `W=128`, `P=16`).

Two questions from the earlier Fix B matrix were tested:
1. **Mixed blocking + async fairness** when both writer classes run concurrently for the full workload (eliminating the async-only tail present when blocking writers finished early in finite-count runs).
2. **Mixed and Batch64 P99.9 tail-latency spikes** (whether the 13.64 ms `mixed` and 21.29 ms `batch64` outliers observed once each in the earlier 20-pair run reproduce).

## Mixed Blocking + Async Fairness

Both writer classes ran concurrently for the entire 128K-put window (`fairness_ratio = blocking_tps_per_worker / async_tps_per_worker`), with 10 paired AB/BA repetitions per cell.

| Cell | Arm | Total TPS | Async TPS/worker | Blocking TPS/worker | Fairness Ratio | Blocking P99 | Blocking P99.9 | Blocking Max | Blocking Max Gap |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fairness_254a_2b_w128` (254 async + 2 blocking) | Fix A (`44e48e00`) | 104,910 | 378.8 | 4,368.2 | **11.53×** | 444.4 µs | 510.5 µs | 1,405.7 µs | 1,138 µs |
| `fairness_254a_2b_w128` (254 async + 2 blocking) | **Fix A+B (`e280b764`)** | **196,519** (+87.3%) | **765.2** (+102.0%) | 1,154.9 | **1.51×** | 1,297.8 µs | 1,480.5 µs | 1,952.9 µs | 1,769 µs |
| `fairness_240a_16b_w128` (240 async + 16 blocking) | Fix A (`44e48e00`) | 116,183 | 285.8 | 2,986.6 | **10.45×** | 610.2 µs | 728.0 µs | 1,432.4 µs | 1,121 µs |
| `fairness_240a_16b_w128` (240 async + 16 blocking) | **Fix A+B (`e280b764`)** | **166,142** (+43.0%) | **627.9** (+120.0%) | 973.8 | **1.55×** | 1,752.9 µs | 2,045.1 µs | 2,586.0 µs | 2,586 µs |

- Under Fix A, blocking writers bypassed the async FIFO queue and achieved **10.45×–11.53×** higher per-worker throughput than async writers while total throughput collapsed to 105K–116K TPS.
- Under merged Fix A+B, unified FIFO admission restores fair resource sharing: blocking writers still achieve **1.51×–1.55×** per-worker throughput with zero starvation (worst-case inter-completion gap **1.77 ms** at 2 blocking writers and **2.59 ms** at 16 blocking writers), while async per-worker throughput more than doubles (**+102% to +120%**) and total throughput increases **+87.3%** (`254a+2b`) and **+43.0%** (`240a+16b`).

## Mixed and Batch64 Tail-Latency Control

Twenty counterbalanced AB/BA repetitions per cell (`128,000` puts for `mixed_w128_p16`, `640,000` puts for `batch64_w128_p16`):

| Cell | Arm | TPS Mean | P99 Mean | P99.9 Median | P99.9 Mean | P99.9 Max | Runs > 2 ms | Runs > 5 ms | NVMe MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mixed_w128_p16` | Fix A (`44e48e00`) | 172,935 | 536.4 µs | 637.1 µs | 672.8 µs | 938.6 µs | 0 / 20 | 0 / 20 | 844.7 |
| `mixed_w128_p16` | **Fix A+B (`e280b764`)** | 172,796 | 532.9 µs | 639.5 µs | 692.6 µs | 1,125.1 µs | 0 / 20 | 0 / 20 | 843.7 |
| `batch64_w128_p16` | Fix A (`44e48e00`) | 1,043,834 | 1,365.3 µs | 1,488.7 µs | 1,494.2 µs | 1,655.2 µs | 0 / 20 | 0 / 20 | 2,229.4 |
| `batch64_w128_p16` | **Fix A+B (`e280b764`)** | 1,040,035 | 1,371.8 µs | 1,510.1 µs | 1,518.8 µs | 1,655.5 µs | 0 / 20 | 0 / 20 | 2,221.4 |

The 13.64 ms (`mixed`) and 21.29 ms (`batch64`) P99.9 outliers from the earlier run did not reproduce in any of the 20 pairs (`0 / 20` runs exceeded 2 ms in either arm).

## Reproduction and Artifacts

- Commits & builds: [builds.json](builds.json) (`base` = `44e48e00e139297dc9574ebe431afdf6182f8b46`, `fix_b` = `e280b76430523db4d81b9246336b2fbcf8c30bb2`), built with `--release --no-default-features`.
- Runner & patches: [scripts/run_fairness_ab.py](scripts/run_fairness_ab.py), [scripts/patch_sustained.py](scripts/patch_sustained.py), [scripts/base-formal.patch](scripts/base-formal.patch), and [scripts/fix_b-formal.patch](scripts/fix_b-formal.patch).
- Host & run records: [host-metadata.json](host-metadata.json), [plan.json](plan.json), [runs.csv](runs.csv), [summary.json](summary.json), and [remote-exit.json](remote-exit.json).
- Limits: Single-segment 128K-put point runs (`--target-sst-size 536870912`) avoid WAL segment rotation; sustained multi-segment runs with rotation are not covered by this capture.
- Raw archive SHA-256: `4234d35419c35a1b36c3f2f9f58b5459c948f323353ddff6c7a5b0fb6e0edf54`.
- After local checksum and 120/120 run verification, Terraform destroyed the temporary VM, boot disk, SSH rule, isolated VPC, subnet, and routes, and `gcloud` inventory checks confirmed all resources absent.
