# RFC 039 / Issue #763 — Fix A (`credit` Before `preparation_permit`) Z3 A/B Benchmark

Standalone paired A/B evaluation of **Fix A** (PR #787: acquire V8 async resource credit before `v8_native_preparation_permit` in `write_point_put_native_v8` and use `try_read_lease()` in `write_v8_point_direct_tokio`) on a temporary GCP Z3 host.

## 1. Environment & Commits

- **Host**: GCP `z3-highmem-16-highlssd` (`us-east1-b`, 16 vCPU, 128 GiB RAM, `taskset -c 0-15`, `--tokio-threads 8`).
- **Storage**: `1ssd` clean `ext4` on `/dev/nvme1n1` (`mkfs.ext4 -F -q -E lazy_itable_init=0,lazy_journal_init=0`, `ext4lazyinit` verified absent).
- **Arms**:
  - `base`: `98a5aed3f2c7f83ad0ad02985055ecb60a43d7ea` (main immediately before PR #787)
  - `fix_a`: `44e48e00e139297dc9574ebe431afdf6182f8b46` (PR #787 merged on `main`)
- **Methodology**:
  - Formal runs: non-`bench` `--release --no-default-features`, 3 interleaved AB/BA paired repetitions per cell (`REPS=3`, 54 formal runs total). Means across the 3 paired reps are reported below.
  - Diagnostic runs: `--release --features bench`, 1 repetition per cell/arm across 5 diagnostic cells (10 runs total).
  - Workload: `wal_async_point` (`100K` ops, `1024B` value, `sample_every=10`; `c1` uses `20K` ops, `sample_every=1`) and `wal_mixed_point_batch` (`16` threads, `2` batch threads, `--wal-batch-size 16`, `100K` ops, `sample_every=10`), `v8` PITR + parallel WAL (`native_async`, Direct Tokio Point enabled by default, `TOYKV_WAL_V8_BATCH_ADMISSION_MAX=1`).
  - Note: `ssd_bw_bench_mibs` is process-wide NVMe sectors written (`nvme_write_mib`) divided by benchmark measurement phase duration (`bench_s`), not sustained hardware SSD bandwidth.

## 2. Formal A/B Results (3-Rep Mean)

| Cell | Base TPS | Fix A TPS | Delta | Base `tps_elapsed` | Fix A `tps_elapsed` | Base P99 / P99.9 | Fix A P99 / P99.9 | CPU/put (Base → Fix A) | SSD BW (Base → Fix A) | B/put (Base → Fix A) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `c256_w128_p16` | 93,998 | 103,431 | **+10.04%** | 82,750 | 90,686 | 3.02 / 3.12 ms | 2.78 / 2.89 ms | 41.74 → 36.53 µs | 852.8 → 926.6 MiB/s | 9,513 → 9,396 |
| `c256_w128_p32` | 93,957 | 103,645 | **+10.31%** | 82,847 | 90,883 | 3.05 / 3.22 ms | 2.80 / 2.91 ms | 41.99 → 36.49 µs | 852.4 → 928.7 MiB/s | 9,513 → 9,396 |
| `c256_w128_p64` | 94,160 | 103,485 | **+9.90%** | 82,962 | 90,798 | 3.03 / 3.15 ms | 2.81 / 2.92 ms | 41.95 → 36.29 µs | 853.8 → 926.5 MiB/s | 9,508 → 9,387 |
| `c512_w256_p16` | 91,588 | 100,295 | **+9.51%** | 81,024 | 88,135 | 6.02 / 6.10 ms | 5.53 / 5.67 ms | 42.71 → 37.19 µs | 833.3 → 900.3 MiB/s | 9,540 → 9,412 |
| `c512_w256_p32` | 93,391 | 102,432 | **+9.68%** | 82,236 | 89,827 | 5.91 / 6.05 ms | 5.40 / 5.52 ms | 42.21 → 36.62 µs | 848.1 → 918.1 MiB/s | 9,522 → 9,398 |
| `c512_w256_p64` | 91,579 | 100,355 | **+9.58%** | 81,058 | 88,232 | 6.04 / 6.19 ms | 5.51 / 5.62 ms | 42.70 → 37.13 µs | 834.5 → 902.4 MiB/s | 9,555 → 9,429 |
| `c512_w512_p16` | 238,601 | 235,103 | -1.47% | 180,237 | 177,415 | 4.17 / 4.81 ms | 4.38 / 5.11 ms | 31.26 → 31.45 µs | 1,939.9 → 1,911.8 MiB/s | 8,526 → 8,529 |
| `c1_w128_p16` | 9,290 | 9,912 | +6.70% | 8,919 | 9,493 | 0.18 / 0.22 ms | 0.19 / 0.22 ms | 64.46 → 62.27 µs | 151.8 → 162.0 MiB/s | 17,138 → 17,138 |
| `mixed_w128_p16` | 173,051 | 172,613 | -0.25% | 145,464 | 145,433 | 0.55 / 0.82 ms | 0.54 / 0.83 ms | 16.77 → 16.86 µs | 844.4 → 840.9 MiB/s | 5,117 → 5,109 |

## 3. Diagnostic Comparison (`--features bench`, 1 Rep)

| Cell | Arm | TPS | avg KV/Grp | Event-Sampled Inflight Tickets (Mean) | `prep_wait/put` | `credit_wait/put` | `credit_wait_count` | DATA SQEs | Eventfd writes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `c256_w128_p16` | `base` | 85,944 | 8.40 | 16.02 | 2,567.95 µs | — | — | 80,632 | 27,464 |
| `c256_w128_p16` | `fix_a` | 85,622 | 8.47 | 15.72 | **0.16 µs** | **2,749.78 µs** | 100,000 | 82,890 | 29,422 |
| `c256_w128_p64` | `base` | 87,214 | 8.49 | 16.32 | 1,976.32 µs | — | — | 79,740 | 26,867 |
| `c256_w128_p64` | `fix_a` | 85,637 | 8.24 | 15.50 | **0.15 µs** | **2,751.17 µs** | 100,000 | 84,933 | 32,211 |
| `c512_w256_p16` | `base` | 84,276 | 8.36 | 16.04 | 5,639.33 µs | — | — | 81,159 | 29,235 |
| `c512_w256_p16` | `fix_a` | 81,787 | 8.04 | 15.18 | **0.17 µs** | **6,000.36 µs** | 100,000 | 83,376 | 31,212 |
| `c512_w256_p64` | `base` | 84,318 | 8.25 | 15.74 | 5,073.27 µs | — | — | 81,280 | 28,257 |
| `c512_w256_p64` | `fix_a` | 81,929 | 8.15 | 15.40 | **0.16 µs** | **5,986.32 µs** | 100,000 | 83,052 | 31,235 |
| `c512_w512_p16` | `base` | 222,515 | 74.29 | 172.56 | 0.26 µs | — | — | 18,572 | 785 |
| `c512_w512_p16` | `fix_a` | 222,707 | 68.12 | 160.01 | 0.23 µs | 0.26 µs | 100,000 | 19,203 | 956 |

DATA and writev SQEs use the difference between `wal_io_end` and `wal_io_start`. All ten starting counters were zero. The regenerated summaries retain the original elapsed times and NVMe measurements.

> **Metric caveat**: `native_async_credit_wait_count` counts **all completed credit acquisition attempts** (including non-blocking fast-path acquisitions, e.g., `100,000` in `c512_w512_p16` where `credit_wait/put = 0.26 µs`), not strictly the number of calls that parked on the async waiter queue.

## 4. Key Takeaways

1. **Fix A cleanly eliminated `v8_native_preparation_permit` contention**: `prep_wait/put` dropped from `2.57–5.64 ms` to `0.15–0.17 µs`, CPU/put improved by `~5 µs` (~12–14%), and `C > W` throughput improved by **+9.5% to +10.3%** (`94.0K → 103.4K` TPS on `c256_w128`, `91.6K → 100.3K` TPS on `c512_w256`).
2. **Observed regressions & diagnostic-mode divergence**:
   - On `c512_w512_p16` (non-overloaded peak), Fix A TPS decreased slightly in all 3 paired repetitions (`238,601 → 235,103` mean, `-1.47%`), and P99.9 latency increased by `+6.2%` (`4.81 → 5.11 ms` mean).
   - On `--features bench` diagnostic runs for overloaded cells (`c256_w128`, `c512_w256`), Fix A TPS was slightly lower than Base (e.g. `85,944 → 85,622` on `c256_w128_p16`), opposite to the `+9.5%–10.3%` gain observed in formal non-`bench` Release runs; one possible explanation is the additional `Instant::now()` instrumentation added around `acquire_v8_async_resource_credit` under `--features bench`.
3. **High-confidence hypothesis for the remaining bottleneck (Fix B)**:
   - Even with `prep_wait` eliminated and `P` raised to `64`, `c256_w128` and `c512_w256` remain pinned at `inflight_tickets_mean ≈ 15–16`, `avg_kv_per_group ≈ 8.0–8.5`, and `~83K` DATA SQEs, with `credit_wait/put` at `2.75 ms` (`c256_w128`) and `6.00 ms` (`c512_w256`).
   - This strongly supports the hypothesis that single-head FIFO wake in `DurabilityStateGuard::drop` + single-head reservation in `WalV8AsyncResourceCreditFuture::poll` serializes ticket window refill into a Tokio scheduling daisy chain; independent A/B validation of Fix B (batch FIFO credit grant) is required to confirm how much throughput and group size recover.

## 5. Archival & Cleanup Verification

- Remote archive `rfc039-i763-fix-a-z3-results.tar.gz` downloaded and SHA-256 verified (`060df7763cc715025d10a5cf7ba330125b35cac15774b0c0c151663190d5b9b4`, `OK`).
- Temporary GCP Z3 VM and all 5 Terraform-managed resources destroyed via `terraform destroy -auto-approve`; all 5 `gcloud ... list --filter="name~gcp-z3fixa" --format=json` checks returned `[]`.
