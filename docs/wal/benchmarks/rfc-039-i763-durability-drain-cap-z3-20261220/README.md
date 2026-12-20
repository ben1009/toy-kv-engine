# RFC 039 / #763 — V8 Durability-Ready DATA Drain Cap A/B/C (Z3 1 SSD)

Opt-in scheduling validation for **PR #796** (`ec61dc6eb728f830473ddfb567a10e63dceecbf9`), testing whether capping `WorkerCommand::Group` draining in `run_worker_loop` **only when a durability operation is `Ready`** (`TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP`) reduces `fsync_enqueue_to_submit` and improves throughput without degrading group size or `writev` coalescing.

- **Arm A (`unset`)**: existing worker receive loop (drains all available DATA commands before staging/submitting).
- **Arm B (`0`)**: skip DATA command draining while a durability operation is `Ready`.
- **Arm C (`8`)**: drain at most 8 DATA groups per iteration while a durability operation is `Ready`.

All runs used one `z3-highmem-16-highlssd` (`us-east1-b`, single clean `ext4` `/dev/nvme1n1`, Linux `7.0.0-1021-gcp`), `taskset -c 0-15`, PITR V8 Parallel, Native Async, Direct Tokio, 8 Tokio workers, `128,000` puts within one segment, 1,024-byte values, `writev=8`, `W=C`, `P=16`, and no compaction. Default behavior in PR #796 remains unchanged (`None`).

## Formal Release Results (45 runs)

Built with `--release --no-default-features`. Five interleaved repetitions per concurrency with rotated arm orders (`[A,B,C]`, `[B,C,A]`, `[C,A,B]`, `[A,C,B]`, `[B,A,C]`).

| C | Arm | TPS Mean | Δ vs A | TPS Median | Wins vs A | CPU µs/put | P50 (µs) | P99 (µs) | P99.9 (µs) | Process NVMe MiB/s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | A (`unset`) | 189,260.1 | — | 189,090.8 | — | 32.92 | 659.3 | 1,227.9 | 1,502.4 | 1,284.0 |
| 128 | **B (`0`)** | **195,300.1** | **+3.19%** | **194,335.0** | **5 / 5** | 33.00 | **639.3** | 1,229.4 | 1,544.2 | **1,316.6** |
| 128 | C (`8`) | 190,831.8 | +0.83% | 190,698.2 | 4 / 5 | 33.19 | 653.7 | 1,245.3 | 1,564.5 | 1,295.2 |
| 256 | A (`unset`) | 211,373.5 | — | 212,605.8 | — | 32.69 | 1,187.1 | 2,397.0 | 2,963.9 | 1,383.1 |
| 256 | B (`0`) | 219,457.0 | +3.82% | 220,150.0 | **5 / 5** | 32.35 | 1,124.2 | 2,369.5 | 2,920.9 | 1,421.7 |
| 256 | **C (`8`)** | **223,218.6** | **+5.60%** | **222,478.1** | **5 / 5** | **32.03** | **1,104.6** | **2,281.2** | **2,822.2** | **1,436.4** |
| 512 | A (`unset`) | 237,952.8 | — | 237,184.9 | — | 31.36 | 2,019.3 | 4,599.2 | 5,310.5 | 1,487.6 |
| 512 | **B (`0`)** | **245,080.2** | **+3.00%** | **243,282.1** | 4 / 5 | **31.05** | **1,957.7** | **4,423.3** | **5,205.4** | **1,527.0** |
| 512 | C (`8`) | 242,853.3 | +2.06% | 242,745.2 | **5 / 5** | 31.09 | 1,978.7 | 4,507.1 | 5,485.5 | 1,523.1 |

`Process NVMe MiB/s` divides subprocess-bracketed `/proc/diskstats` written bytes by full subprocess `wall_s` (including DB open/close), so it reflects whole-process average write rate rather than benchmark-only device bandwidth. Benchmark-only TPS is measured separately by `write-perf`.

Both **Arm B** and **Arm C** outperformed **Arm A** at every concurrency tested. Arm B won C128 (`+3.19%`, 5/5) and C512 (`+3.00%`, 4/5, lower CPU and P50/P99/P99.9); Arm C won C256 (`+5.60%`, 5/5, lower CPU and P50/P99/P99.9).

## Diagnostic Results (9 runs — separate instrumented build)

Built with `--release --features bench` and run with `--wal-durability-cycle-trace`, `TOYKV_BENCH_V8_WORKER_CRITICAL_PATH=1`, `TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW=1`, and `TOYKV_BENCH_V8_WORKER_MAX_INFLIGHT_FSYNCS=1` (1 run per cell).

| C | Arm | TPS | KV/grp | DATA SQEs | writev SQEs | writev bufs | `cap_hits` | `drained` | `deferred` | prevT7→T3 | T3→T4 | T4→T5 | T5→T6 | T6→T7 | fsync enq→sub | front enq→sub |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | A | 173,188.4 | 36.75 | 30,315 | 22,173 | 119,858 | 0 | 52,857 | 0 | 51.48 µs | 48.66 µs | 17.57 µs | 72.82 µs | 21.41 µs | 17.06 µs | 7.11 µs |
| 128 | B | 176,517.7 | 36.36 | 28,377 | 21,987 | 121,610 | 5,717 | 0 | 50,418 | 67.19 µs | 49.22 µs | **2.85 µs** | 64.91 µs | 21.58 µs | **2.33 µs** | **0.81 µs** |
| 128 | C | 177,173.6 | 36.95 | 29,062 | 21,742 | 120,680 | 2,935 | 35,072 | 19,874 | 52.48 µs | 48.96 µs | 15.39 µs | 70.17 µs | 21.32 µs | 14.89 µs | 4.81 µs |
| 256 | A | 202,641.3 | 52.89 | 26,137 | 20,798 | 122,661 | 0 | 55,016 | 0 | 62.69 µs | 55.67 µs | 25.46 µs | 87.46 µs | 29.19 µs | 24.93 µs | 9.49 µs |
| 256 | B | 199,467.8 | 52.37 | 25,019 | 20,725 | 123,706 | 4,448 | 0 | 52,467 | 69.42 µs | 61.74 µs | **2.71 µs** | 98.35 µs | 29.71 µs | **2.18 µs** | **0.87 µs** |
| 256 | C | 201,481.8 | 52.68 | 25,242 | 20,420 | 123,178 | 2,643 | 29,292 | 26,030 | 62.82 µs | 61.96 µs | 18.23 µs | 88.79 µs | 29.13 µs | 17.70 µs | 5.29 µs |
| 512 | A | 218,534.8 | 76.69 | 22,659 | 19,358 | 124,699 | 0 | 58,943 | 0 | 78.68 µs | 72.69 µs | 45.69 µs | 113.11 µs | 39.82 µs | 45.16 µs | 13.91 µs |
| 512 | B | 223,949.8 | **80.71** | **21,863** | 19,243 | 125,380 | 3,004 | 0 | 53,401 | 81.47 µs | 84.08 µs | **2.11 µs** | **152.00 µs** | 40.10 µs | **1.61 µs** | **0.98 µs** |
| 512 | C | 219,178.2 | 61.93 | 23,771 | 20,067 | 124,296 | 2,796 | 28,059 | 26,782 | 66.37 µs | 64.26 µs | 18.17 µs | 98.85 µs | 34.22 µs | 17.64 µs | 5.76 µs |

Note: `deferred` accumulates the `commands.len()` queue-depth snapshot observed each time the drain cap triggers. It may include control commands and recount entries deferred across multiple cap hits; it is not a deduplicated count of DATA groups.

## Key Findings

- **Queueing delay eliminated without hurting coalescing**: At C512, Arm B (`cap=0`) cut `fsync_enqueue_to_submit` from **45.16 → 1.61 µs** (−96.4%) and `frontier_enqueue_to_submit` from **13.91 → 0.98 µs** (−93.0%), while group size rose (`76.69 → 80.71` KV/group) and total DATA SQEs dropped (`22,659 → 21,863`).
- **Why net TPS gained +3%–5.6% rather than ~10% (hypothesis)**: At C512, `T5 → T6` (`Fsync` submit → observed CQE) rose from **113.11 → 152.00 µs** under Arm B. Moving pre-submit work into the `Fsync` execution window is consistent with the observed shift, though the current trace cannot separate how much of the added `T5 → T6` time came from kernel/device contention versus worker CQE processing delay.
- **Arm B vs Arm C**: Arm B hit the cap `3,004–5,717` times with `0` DATA groups drained while Durability was `Ready` (`50,418–53,401` cumulative deferred queue-depth counts), whereas Arm C drained `28,059–35,072` groups and recorded `19,874–26,782` deferred queue-depth counts.

## Limits

- Single-segment 128K-put point runs (`--target-sst-size 536870912`) avoid WAL segment rotation; sustained multi-segment rotation runs are not covered.
- Formal cells have 5 interleaved reps and diagnostic cells have 1 rep per cell (diagnostic runs use an instrumented `bench` build and are reported separately).
- This report validates the opt-in knob in PR #796; it does not change any production default.

## Reproduction and Artifacts

- Source commit: `ec61dc6eb728f830473ddfb567a10e63dceecbf9` (PR #796), recorded in [builds.json](builds.json) and [host-metadata.json](host-metadata.json).
- Runner: [scripts/run_drain_abc.py](scripts/run_drain_abc.py) (pinned to `ec61dc6eb728f830473ddfb567a10e63dceecbf9`; requires a fresh `RESULTS_DIR`; computes `nvme_process_mib_per_s` over full-process `wall_s`; `--recompute` honors `remote-exit.json` and validates per-run `run_id`, `sha`, `arm`, `exit_code == 0`, and `ops == 128000`). [runs.csv](runs.csv) and [summary.json](summary.json) were regenerated directly from the 54 raw `result.json` + `run-metadata.json` files.
- Plan & exit record: [plan.json](plan.json), [remote-exit.json](remote-exit.json).
- Raw archive SHA-256: `5c6a6ca0c6356257c468886a8aea4ecdf16f153120c8610306dcdfced194a101` (verified `OK`).
- Integrity verification: `summary.json` `complete: true` (`54/54`), `remote-exit.json` `failed: false` (`runs_started: 54`), all 54 run IDs verified with `result.json` + matching `run-metadata.json`.
- After local verification, Terraform destroyed all 5 temporary GCP resources and `gcloud` inventory checks confirmed `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
