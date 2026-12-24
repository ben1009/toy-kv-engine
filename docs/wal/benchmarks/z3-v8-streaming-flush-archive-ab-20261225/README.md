# Z3 Single-SSD A/B Verification: RFS7 vs RFS6 (PR #855)

Same-host 18-run counterbalanced A/B verification comparing:
- **Arm A (RFS6 baseline)**: `d5d9b513384c2ae118bdc00f34336fc79f0457f6` (PR #853)
- **Arm B (RFS7 streaming SST & verified V8 archive + 16 MiB `sync_file_range`)**: `ec4d4df5e1a3ce85c94da3fa3874701491381f93` (PR #855)

Both arms run true zero-env production defaults on a single NVMe Local SSD (`/dev/nvme1n1`, `ext4`, `rw,noatime`) on a `z3-highmem-16-highlssd` host in `us-east1-b` (512 MiB WAL segments, 512 MiB target SST size, C512, 8 Tokio workers, `memtable_limit=8`, `compaction=none`).

## Summary of Formal Results (10s steady, `--no-default-features`, 3 reps interleaved)

| Metric | 1 KiB A (RFS6) | 1 KiB B (RFS7) | 1 KiB Delta | 256 B A (RFS6) | 256 B B (RFS7) | 256 B Delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPS (mean) | 153,513 | **174,770** | **+13.85%** (3/3 wins) | 240,951 | **254,916** | **+5.80%** (3/3 wins) |
| P99 latency (ms) | 9.03 | **7.89** | **−12.61%** | 5.26 | **3.95** | **−24.85%** |
| P99.9 latency (ms) | 130.28 | 165.58 | +27.10% | 47.82 | **6.04** | **−87.38%** |
| Max latency (ms) | 1,803.65 | **1,154.73** | **−35.98%** | 151.00 | 152.57 | +1.04% |
| Drain elapsed (ms) | 3.44 | 5.48 | +59.39% | 2.09 | 2.52 | +20.46% |
| Peak RSS (MiB) | 4,341.54 | **3,415.15** | **−21.34%** (−926 MiB) | 3,021.58 | **2,803.47** | **−7.22%** (−218 MiB) |
| Device write BW (MiB/s) | 689.23 | **854.99** | **+24.05%** | 377.53 | 380.02 | +0.66% |
| Device avg QD | 48.63 | **5.51** | **−88.67%** | 21.79 | **2.31** | **−89.38%** |
| `v8-pitr-archive` CPU (%) | 39.91% | **34.67%** | **−13.14%** | 0.00% | 0.00% | — |
| Tokio workers CPU sum (%) | 470.36% | 538.24% | +14.43% | 618.70% | 641.68% | +3.71% |

> Note on `1 KiB` P99.9: `formal_c512_1k_512m_b_r1` hit `286.65 ms` while `r2`/`r3` were `104.84 ms` / `105.25 ms` (lower than Arm A's `106.23 / 147.74 / 136.86 ms`).

## Diagnostic Results (10s, `--features bench`, 1 rep each)

| Metric | 1 KiB A (RFS6) | 1 KiB B (RFS7) | 256 B A (RFS6) | 256 B B (RFS7) |
| --- | ---: | ---: | ---: | ---: |
| TPS | 149,858 | **172,243** | 219,665 | **233,966** |
| P99 (ms) | 8.30 | **7.84** | 6.72 | **4.00** |
| P99.9 (ms) | 103.99 | **68.89** | 55.92 | **6.61** |
| Max (ms) | 1,778.01 | **1,153.90** | 140.59 | **132.30** |
| `flush_total` (ms) | 4,995.59 | 5,708.63 | 0.00 | 0.00 |
| `flush_build_sst` (ms) | 4,990.09 | 5,700.36 | 0.00 | 0.00 |
| `flush_encode_sst` (ms) | — | 4,878.58 | — | 0.00 |
| `flush_hash_sst` (ms) | 557.37 | 1,395.68* | 0.00 | 0.00 |
| `flush_sync_sst` (ms) | — | 25.10 | — | 0.00 |
| `flush_manifest_and_publish` (ms) | 0.46 | 0.84 | 0.00 | 0.00 |
| `flush_drop_memtable` (ms) | 1.09 | 1.60 | 0.00 | 0.00 |
| `flush_wait_state_lock` max (ms) | 0.32 | 0.36 | 0.00 | 0.00 |
| `flush_wait_flush_lock` max (ms) | 0.00 | 0.00 | 0.00 | 0.00 |
| `archive_read_source` (ms) | 3,355.25 | 61.53† | 2,313.07 | 94.76† |
| `archive_verify_objects` (ms) | 92.45 | 86.20 | 147.37 | 148.96 |
| `archive_stage_and_sync` (ms) | 1,567.34 | 3,109.79† | 1,145.68 | 1,871.06† |
| `pitr_archive_total` (ms) | 5,091.71 | **3,257.66** (−36.0%) | 3,666.74 | **2,114.90** (−42.3%) |
| `v8-pitr-archive` CPU (%) | 38.62% | **34.09%** | 0.00% | 0.00% |

\* In RFS7, `flush_hash_sst` is a sub-phase **inside** `flush_encode_sst` (do not double-count), and `StreamingSstWriter::write_all` currently calls `Instant::now()` + `Sha256::update(bytes)` per small block rather than per 256 KiB `BufWriter` chunk.
† In RFS7, `archive_read_source` covers only reading the seal sidecar; the single-pass streaming WAL read + SHA-256 + write + `sync_all()` + catalog sync all execute under `archive_stage_and_sync`.

## Sustained 30s Diagnostic Results (Arm B RFS7 only, `--features bench`)

| Metric | `1 KiB` (30s) | `256 B` (30s) |
| --- | ---: | ---: |
| TPS | **172,899** | **202,312** |
| P99 (ms) | 8.18 | 5.68 |
| P99.9 (ms) | 70.32 | 11.67 |
| Max (ms) | 1,126.69 | 1,153.24 |
| Drain elapsed (ms) | 8.75 | 11.02 |
| `v8-pitr-archive` CPU (%) | 31.79% | 19.02% |
| Rotation events | 14 | 7 |
| `flush_build_sst` count / total (ms) | 14 / 15,200.23 | 6 / 5,965.14 |
| `flush_encode_sst` total (ms) | 12,472.10 | 5,467.59 |
| `flush_hash_sst` total (ms, subset of encode) | 3,682.07 | 851.39 |
| `flush_sync_sst` total (ms) | 46.75 (~3.3 ms/SST) | 14.27 (~2.4 ms/SST) |
| `flush_manifest_and_publish` total (ms) | 3.88 | 1.40 |
| `flush_drop_memtable` max (ms) | 0.62 | 0.57 |
| `archive_read_source` total (ms) | 180.35 | 267.49 |
| `archive_stage_and_sync` total (ms) | 9,072.04 | 4,500.49 |
| `pitr_archive_total` total (ms) | 9,498.59 (~678 ms/seg) | 5,160.49 (~737 ms/seg) |

Across **all 36 rotation events** (7 Arm A, 29 Arm B), `archive_queue_depth_at_enqueue` stayed `1/4` (`bp_wait_max = 0.007 ms` on Arm B, `0.0007 ms` on Arm A).

## Key Takeaways & Next Step (RFS8 Candidate)

1. **Streaming + 16 MiB `sync_file_range` eliminated dirty-page bursts**: device average QD dropped **−88.7% (`1 KiB`: 48.63 → 5.51)** and **−89.4% (`256 B`: 21.79 → 2.31)**, `flush_sync_sst` averaged only **~2.4–3.3 ms/SST**, and peak RSS fell **−926 MiB (−21.3%)** on `1 KiB` and **−218 MiB (−7.2%)** on `256 B`.
2. **Archive throughput improved dramatically**: `pitr_archive_total` fell **−36.0%** (`1 KiB`) and **−42.3%** (`256 B`), averaging **~678 ms / 512 MiB segment** in sustained 30s `1 KiB`.
3. **Clear next optimization (RFS8)**: `StreamingSstWriter::write_all` currently invokes `Sha256::update(bytes)` (and `Instant::now()` in `bench`) on every small 4 KiB block instead of hashing each coalesced 256 KiB buffer chunk right before flushing to the `File`. Coalescing SHA-256 updates onto the 256 KiB write buffer should cut `flush_hash_sst` back down to/below RFS6's single-shot SHA-NI speed while preserving streaming memory usage.

## Artifacts & Verification

- `run_rfs7_ab_z3.py` — benchmark runner (includes `flush_encode_sst` and `flush_sync_sst` in `STALL_PHASE_NAMES`)
- `runs.csv` — all 18 run records (LF line endings)
- `rotation_events.csv` — all 36 rotation events (LF line endings)
- `builds.json` — exact checkout SHAs and binary SHA-256s
- `summary.json` — `complete: true`, `planned_runs: 18`, `completed_runs: 18`
- Local retained archive SHA-256: `957caa575c7d4f37b78a185fa3c129374e24579e7f1e58037805beec8f5df045`
