# V8 Solo Direct DATA Qualification (RFC 029 B5)

Same-host GCP qualification of RFC 029 (`dd2bd4c1` Worker vs `3b0f64ad` Worker vs `3b0f64ad` SoloDirect) on `c4-standard-16-lssd` in `us-central1-a`, with ext4 over two bundled NVMe Local SSDs in RAID0, fresh databases per run, `--compaction none`, direct FRONTIER, Cursor Direct, and 1 MiB Point extent lookahead.

## Point1 A/B/C (5 Alternating Blocks, 15 Scored Runs + 3 Diagnostic Runs)

Each run executed 100,000 successful 1 KiB Point puts with full latency sampling (`--latency-sample-every 1`).

- **Arm A**: `dd2bd4c1` (`Worker` backend)
- **Arm B**: `3b0f64ad` (`Worker` backend, `TOYKV_WAL_V8_DATA_BACKEND=worker`)
- **Arm C**: `3b0f64ad` (`SoloDirect` backend, `TOYKV_WAL_V8_DATA_BACKEND=solo_direct`, `TOYKV_WAL_V8_SOLO_SERIAL_POINT=1`)

### Scored Medians

| Metric | Arm A (`dd2bd4c1` Worker) | Arm B (`3b0f64ad` Worker) | Arm C (`3b0f64ad` SoloDirect) | RFC 029 Target |
| --- | ---: | ---: | ---: | --- |
| Throughput (Put/s) | 8,668.5 | 8,833.9 | **12,363.2** | ≥ 10,000/s & ≥ +10% (**Pass**) |
| Process CPU / Put (μs) | 52.25 | 51.84 | **22.57** | ≤ 45 μs & ≥ −10% (**Pass**) |
| Context Switches / Put | 4.13 | 4.13 | **2.12** | ≥ −40% (**Pass**) |
| P50 Latency (ms) | 0.1057 | 0.1052 | **0.0742** | — |
| P99 Latency (ms) | 0.3937 | 0.3907 | **0.3287** | ≤ +5% (**Pass**) |
| `fdatasync` / Put (μs) | 5.53 | 5.85 | **4.60** | — |

### Relative Comparisons

| Comparison | Put/s | CPU / Put | Ctxt / Put | P50 | P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| B vs A (Worker regression) | +1.91% | −0.79% | −0.04% | −0.46% | −0.76% |
| C vs B (SoloDirect gain) | **+39.95%** | **−56.46%** | **−48.49%** | −29.52% | −15.87% |
| C vs A (Net RFC 029 gain) | **+42.62%** | **−56.81%** | **−48.51%** | −29.85% | −16.51% |

### Separate Diagnostic Runs (`--wal-sync-diagnostics --wal-cpu-attribution-sample-every 64`)

| Run | Put/s | CPU / Put (μs) | `fdatasync` (μs) | FRONTIER Write (μs) | Worker CQEs | Worker `eventfd` | Owner Scans | Events Drained | `data.o_direct` | `cursor_direct` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `diag-A` | 8,606.9 | 53.78 | 6.22 | 32.74 | 100,000 | 100,000 | 200,000 | 100,000 | `true` | `true` |
| `diag-B` | 8,534.2 | 54.31 | 6.40 | 33.35 | 100,000 | 100,000 | 200,000 | 100,000 | `true` | `true` |
| `diag-C` | 12,427.5 | 22.81 | 4.95 | 31.58 | 0 | 0 | 100,000 | 100,000 | `true` | `true` |

Archive SHA-256: `6ccded810d144fa130b966bd9cbd987adc20ba92bae9615d303254ad0631906b` (15/15 scored runs + 3 diagnostic runs verified).

## Worker Regression Matrix (4 Alternating Pairs per Workload, 32 Runs)

Same-host comparison of Arm A (`dd2bd4c1` Worker) and Arm B (`3b0f64ad` Worker) across `Point8` (8 threads, 100K ops), `Point16` (16 threads, 100K ops), `Batch16` (8 threads, 250K ops, batch 16), and `Batch64` (8 threads, 500K ops, batch 64) with `--latency-sample-every 100`.

| Workload | Arm A (Put/s) | Arm B (Put/s) | Throughput Δ | CPU / Put Δ | P50 Δ | P99 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Point8 | 37,114.2 | 37,020.7 | −0.25% | −0.32% | +1.17% | −0.98% |
| Point16 | 54,647.5 | 54,223.4 | −0.78% | −1.36% | −0.87% | +12.28% |
| Batch16 | 283,842.7 | 285,139.5 | +0.46% | −1.88% | −0.11% | +1.49% |
| Batch64 | 609,413.3 | 608,745.4 | −0.11% | −0.59% | −1.49% | +20.23% |

Throughput and CPU/Put are flat across all four Worker workloads. At `--latency-sample-every 100`, `Batch64` (7,812 batches) and `Point16` (~62 samples/thread) have small P99 sample counts, making single-run tail samples sensitive to outlier jitter.

Archive SHA-256: `ef20a36ef4ea96ddd81b6ecb32f973e8189898f4834a8ee7c0eed49de6b671ac` (32/32 runs verified).

## Worker P99 Full-Latency Retest (5 Alternating Pairs per Workload, 20 Runs)

Targeted retest of `Point16` (16 writers, 100,000 puts) and `Batch64` (8 writers, 500,000 puts, `--wal-batch-size 64`) comparing Arm A (`dd2bd4c1` Worker) vs Arm B (`3b0f64ad` Worker) with full latency sampling (`--latency-sample-every 1`) and 5 alternating pairs per workload.

### Paired Medians (Arm B vs Arm A)

| Workload | Arm A Median (Put/s) | Arm B Median (Put/s) | Paired Throughput Δ | Paired CPU / Put Δ | Paired P50 Δ | Paired P99 Δ | Acceptance (`CPU ≤ +2%`, `Tput ≥ −2%`, `P99 ≤ +5%`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `Point16` | 54,177.2 | 54,467.6 | **+0.54%** | **−0.83%** | −0.91% | **−0.25%** | **Pass** |
| `Batch64` | 611,102.8 | 611,466.4 | **+0.07%** | **−0.56%** | −0.03% | **−0.38%** | **Pass** |

### Per-Pair Results (`Point16`, `--latency-sample-every 1`)

| Pair | Arm A Put/s | Arm B Put/s | Throughput Δ | Arm A CPU (μs) | Arm B CPU (μs) | CPU Δ | Arm A P99 (ms) | Arm B P99 (ms) | P99 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 (`A→B`) | 54,177.2 | 54,467.6 | +0.54% | 52.05 | 51.62 | −0.83% | 0.7685 | 0.7703 | +0.24% |
| 2 (`B→A`) | 53,534.8 | 54,581.1 | +1.95% | 52.17 | 52.10 | −0.14% | 0.7822 | 0.7765 | −0.74% |
| 3 (`A→B`) | 54,367.7 | 54,227.6 | −0.26% | 52.56 | 51.57 | −1.89% | 0.7735 | 0.7677 | −0.75% |
| 4 (`B→A`) | 54,247.7 | 53,994.4 | −0.47% | 51.73 | 52.01 | +0.55% | 0.7742 | 0.7870 | +1.65% |
| 5 (`A→B`) | 54,034.8 | 54,634.6 | +1.11% | 52.21 | 51.76 | −0.85% | 0.7774 | 0.7755 | −0.25% |

### Per-Pair Results (`Batch64`, `--latency-sample-every 1`)

| Pair | Arm A Put/s | Arm B Put/s | Throughput Δ | Arm A CPU (μs) | Arm B CPU (μs) | CPU Δ | Arm A P99 (ms) | Arm B P99 (ms) | P99 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 (`A→B`) | 610,481.8 | 607,707.3 | −0.45% | 3.98 | 3.96 | −0.56% | 1.4265 | 1.3986 | −1.95% |
| 2 (`B→A`) | 613,656.2 | 610,291.6 | −0.55% | 4.03 | 3.98 | −1.29% | 1.3658 | 1.3913 | +1.87% |
| 3 (`A→B`) | 611,393.4 | 611,961.7 | +0.09% | 3.96 | 4.02 | +1.41% | 1.3777 | 1.3725 | −0.38% |
| 4 (`B→A`) | 601,547.0 | 611,466.4 | +1.65% | 4.00 | 4.01 | +0.21% | 1.4078 | 1.3913 | −1.17% |
| 5 (`A→B`) | 611,102.8 | 611,559.6 | +0.07% | 3.98 | 3.95 | −0.94% | 1.3871 | 1.4020 | +1.07% |

Archive SHA-256: `a93c3046ce36db23251106bc70cb691a65fa4b7a14f69f02f795dba753567c50` (20/20 runs verified, `summary.json` `complete: true`, `remote-exit.json` `failed: false`).

## Cleanup Verification

All three runs destroyed all temporary Terraform resources (`gcp-b5-solo-direct-host`, `gcp-b5-solo-direct-host-ssh`, `gcp-b5-solo-direct-subnet`, `gcp-b5-solo-direct-net`, and `environment_lifetime`) and verified via `gcloud compute instances list`, `firewall-rules list`, and `networks list` that zero temporary resources remained.
