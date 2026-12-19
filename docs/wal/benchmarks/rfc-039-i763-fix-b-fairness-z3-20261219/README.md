# RFC 039 / #763 — V8 Fix B Mixed Fairness and Tail-Latency Validation (Z3 1 SSD)

Follow-up validation to [rfc-039-i763-fix-b-z3-20261219](../rfc-039-i763-fix-b-z3-20261219/README.md),
comparing **Fix A** (`44e48e00e139297dc9574ebe431afdf6182f8b46`) against merged
**Fix A + B** (`e280b76430523db4d81b9246336b2fbcf8c30bb2`) across **120 counterbalanced formal Release runs**
on one `z3-highmem-16-highlssd` (`us-east1-b`, single clean `ext4` `/dev/nvme1n1`, PITR V8 Parallel,
Native Async, Direct Tokio, 1,024-byte values, `W=128`, `P=16`).

Two questions from the earlier Fix B matrix were tested:
1. **Mixed blocking + async fairness** using one shared operation budget.
2. **Mixed and Batch64 P99.9 tail-latency spikes** (whether the 13.64 ms `mixed` and 21.29 ms `batch64` outliers observed once each in the earlier 20-pair run reproduce).

## Mixed Blocking + Async Fairness

The two writer classes shared a 128K-put window (`fairness_ratio = blocking_tps_per_worker / async_tps_per_worker`), with 10 paired AB/BA repetitions per cell.

| Cell | Arm | Total TPS | Async TPS/worker | Blocking TPS/worker | Fairness Ratio | Blocking P99 | Blocking P99.9 | Blocking Max | Blocking Max Gap |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fairness_254a_2b_w128` (254 async + 2 blocking) | Fix A (`44e48e00`) | 104,910 | 378.8 | 4,368.2 | **11.53×** | 444.4 µs | 510.5 µs | 1,405.7 µs | 1,138 µs |
| `fairness_254a_2b_w128` (254 async + 2 blocking) | **Fix A+B (`e280b764`)** | **196,519** (+87.3%) | **765.2** (+102.0%) | 1,154.9 | **1.51×** | 1,297.8 µs | 1,480.5 µs | 1,952.9 µs | 1,769 µs |
| `fairness_240a_16b_w128` (240 async + 16 blocking) | Fix A (`44e48e00`) | 116,183 | 285.8 | 2,986.6 | **10.45×** | 610.2 µs | 728.0 µs | 1,432.4 µs | 1,121 µs |
| `fairness_240a_16b_w128` (240 async + 16 blocking) | **Fix A+B (`e280b764`)** | **166,142** (+43.0%) | **627.9** (+120.0%) | 973.8 | **1.55×** | 1,752.9 µs | 2,045.1 µs | 2,586.0 µs | 2,586 µs |

- Under Fix A, blocking writers bypassed the async FIFO queue and achieved **10.45×–11.53×** the per-worker throughput of async writers while total throughput collapsed to 105K–116K TPS.
- With Fix A+B, blocking throughput per worker was **1.51–1.55 times** async throughput.
  Both classes made progress in every recorded run. The worst observed gaps
  between consecutive blocking completions were 1.77 ms and 2.59 ms.
  These exclude time before the first and after the last completion and cannot
  rule out starvation in longer runs. Async throughput per worker rose 102–120%.
  Aggregate TPS won 10/10 pairs in each cell. Whole-process TPS rose 72.4% and 36.8%.
- **Blocking P99 increased 192%** at 254a+2b (444.4 to 1,297.8 µs)
  and **187%** at 240a+16b (610.2 to 1,752.9 µs). The aggregate gain
  comes with a substantial cost for blocking writers.

## Mixed and Batch64 Tail-Latency Control

Twenty counterbalanced AB/BA repetitions per cell (`128,000` puts for `mixed_w128_p16`, `640,000` puts for `batch64_w128_p16`):

| Cell | Arm | TPS Mean | P99 Mean | P99.9 Median | P99.9 Mean | P99.9 Max | Runs > 2 ms | Runs > 5 ms | Process NVMe MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mixed_w128_p16` | Fix A (`44e48e00`) | 172,935 | 536.4 µs | 637.1 µs | 672.8 µs | 938.6 µs | 0 / 20 | 0 / 20 | 727.5 |
| `mixed_w128_p16` | **Fix A+B (`e280b764`)** | 172,796 | 532.9 µs | 639.5 µs | 692.6 µs | 1,125.1 µs | 0 / 20 | 0 / 20 | 725.3 |
| `batch64_w128_p16` | Fix A (`44e48e00`) | 1,043,834 | 1,365.3 µs | 1,488.7 µs | 1,494.2 µs | 1,655.2 µs | 0 / 20 | 0 / 20 | 1,561.1 |
| `batch64_w128_p16` | **Fix A+B (`e280b764`)** | 1,040,035 | 1,371.8 µs | 1,510.1 µs | 1,518.8 µs | 1,655.5 µs | 0 / 20 | 0 / 20 | 1,560.0 |

The 13.64 ms (`mixed`) and 21.29 ms (`batch64`) P99.9 outliers from the earlier run did not reproduce in any of the 20 pairs (`0 / 20` runs exceeded 2 ms in either arm).

## Measurement audit and future reruns

The archived scripts and data below are unchanged. In all 40 fairness rows,
`async_puts + blocking_puts = ops = 128000`. The archived patch used the
planned count in the result, rate and latency accounting even if the 30 s
timer expired early. The completed counts validate these particular rates.
Blocking latency included every completion, async latency sampled every
tenth key. Compare each class across arms. Pooled latency overweights blocking
writers. The table above averages per-run `nvme_write_mib / elapsed_s`.
Ignore the historical `ssd_bw_bench_mibs` field and its summary because
they divide process bytes by the shorter timed interval.

[rerun.patch](rerun.patch) applies only to future captures. From this directory,
prepare a fresh copy of the runner and patch generator.

```sh
out=$(mktemp -d)
cp scripts/*.py "$out/"
patch -d "$out" -p1 < rerun.patch
python3 -m compileall -q "$out"
```

On a fresh dedicated host with the same single SSD already mounted at
`/mnt/test-ssd` from `/dev/nvme1n1`, place both patched files directly in
`/home/tester` and run `python3 /home/tester/run_fairness_ab.py` as tester.
The patched runner skips disk formatting, builds both binaries from scratch,
requires fresh v2 paths, and rejects stale archives and checksum files.
It uses completed counts, samples every put in both fairness classes and
reports process bandwidth. A zero-progress class fails the run. The success
marker is published only after the archive and digest. Sampling overhead
changes with this patch. Compare new
arms together and retain the archived runs as a separate series.

## Reproduction and Artifacts

- Commits & builds: [builds.json](builds.json) (`base` = `44e48e00e139297dc9574ebe431afdf6182f8b46`, `fix_b` = `e280b76430523db4d81b9246336b2fbcf8c30bb2`), built with `--release --no-default-features`.
- Runner & patches: [scripts/run_fairness_ab.py](scripts/run_fairness_ab.py), [scripts/patch_sustained.py](scripts/patch_sustained.py), [scripts/base-formal.patch](scripts/base-formal.patch), and [scripts/fix_b-formal.patch](scripts/fix_b-formal.patch).
- Host & run records: [host-metadata.json](host-metadata.json), [plan.json](plan.json), [runs.csv](runs.csv), [summary.json](summary.json), and [remote-exit.json](remote-exit.json).
- Limits:
  - Single-segment 128K-put point runs (`--target-sst-size 536870912`) avoid WAL segment rotation; sustained multi-segment runs with rotation are not covered by this capture.
  - Each fairness run lasted ~0.65–1.22 seconds without a unified start barrier between async and blocking workers, so these results do not establish long-term steady-state fairness.
  - `Blocking Max Gap` measures only the interval between consecutive successful blocking completions (excluding any wait before the first completion or after the last completion).
- Raw archive SHA-256: `4234d35419c35a1b36c3f2f9f58b5459c948f323353ddff6c7a5b0fb6e0edf54`.
- After local checksum and 120/120 run verification, Terraform destroyed the temporary VM, boot disk, SSH rule, isolated VPC, subnet, and routes, and `gcloud` inventory checks confirmed all resources absent.
