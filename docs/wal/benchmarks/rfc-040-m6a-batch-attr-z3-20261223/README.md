# RFC 040 M6a: Batch64 / Batch16 / Mixed / C512 Attribution Experiment (Z3 1 SSD)

> **Diagnostic Attribution Run**: All 36 runs used `--release --features bench --locked` to collect split worker-CPU, HOL, SQE, and `v8_header_flags` telemetry. These numbers are **diagnostic** and must not be reported as unprofiled formal Release throughput scores.

- **Source commit**: `1ac543d934f53ef13a4d217051e43b4d3bed4b97` (`main` after merging PR #830)
- **Hardware**: `z3-highmem-16-highlssd` (16 vCPUs, single NVMe Local SSD `/dev/nvme1n1`, ext4 `noatime`, `x86_64`)
- **Matrix**: **36 diagnostic runs** (3 Latin-square reps × 4 cells × 3 arms), `36/36` completed
- **Header-flag verification**: Every `arm_c` run reported `v8_header_flags_start = 1` and `v8_header_flags_end = 1` (`WAL_V8_HEADER_FLAG_PACKED_DATA`); every `arm_a` and `arm_b` run reported `0 / 0`.
- **Binary provenance**: Compiled in the initial invocation (`45.61s`), which exited before run 1 waiting for post-build `ext4lazyinit`/writeback idle; reused in the 36/36 run (`diag_build_s: 0.0`) with SHA-256 `87af648b0bbe5d8b15e25dc67431d3bf24aa8706c17ed4a5fc5a5ce94a144456` verified before every run.

## Root Cause of the `batch64` Deferred-Placement Regression

The split worker CPU timers isolate the bottleneck unambiguously:

- **`batch64` (`10,000` batches / `640,000` ops, ~`0.53s` measured)**:
  - `arm_a` (default): `1,197.4K KV/s`, `data_sqes = 2,971`, `writev = 2,405 / 9,434`, `fsync = 1,258`.
  - `arm_b` (deferred): `1,025.0K KV/s` (**−14.40%**), `data_sqes = 2,714` (**lower** than `arm_a`), `writev = 1,783 / 9,069`, `fsync = 1,319` (+4.8%).
  - `arm_c` (deferred + packing): `1,021.7K KV/s` (**−0.32% vs `arm_b`**).
  - **Worker drain CPU breakdown (`arm_b`)**:
    - **`worker_deferred_stamp_cpu_ns`**: **`85.54 ms`** (**89.6% of total drain CPU**)
    - `worker_deferred_placement_cpu_ns`: `9.98 ms` (10.4%)
    - `worker_packed_encode_cpu_ns`: `0.00 ms`
  - **Stall counters (`arm_b`)**:
    - `worker_deferred_extent_pending_stalls`: **`2,221`** (note: `PointOnlyLookahead` uses `FallocateOnly` for multi-fragment batches, and the worker polls `pending_extent_tickets` with a 200 µs deadline)
    - `worker_deferred_hol_blocked_polls`: `345` (`19.11 ms` **worker-observed** HOL wall time — not exact producer encode wait)
    - `worker_deferred_allocator_busy_retries`: `11`
- **`batch16` (`16,000` batches / `256,000` ops)**:
  - Same pattern: **`stamp_cpu = 47.80 ms`** (73.5% of drain CPU) vs `placement_cpu = 17.26 ms`, `extent_pending_stalls = 1,367`, `hol = 540 (10.93 ms)`.
- **`c512_point_1k` (`128,000` ops)**:
  - `arm_b` (unpacked): `stamp_cpu = 107.56 ms`, `placement_cpu = 93.07 ms`, `128,000` DATA buffers (`1.000` tickets/page), `sqe = 10,763`, TPS `200.9K`.
  - `arm_c` (packed): `stamp_cpu = 0.39 ms`, `packed_encode_cpu = 50.06 ms`, `placement_cpu = 148.76 ms`, **`43,999` DATA buffers (`2.926` tickets/packed page, `2.909` tickets/DATA page)**, `sqe = 5,378` (−68.8% vs `arm_a`), `bytes/op = 3,041.6 B` (−64.3% vs `arm_a`), TPS **`247.0K` (+26.70%)**.

## Summary Table (3-rep diagnostic means)

| Cell | Arm | TPS | B/op | Flags (S/E) | DATA SQE | Writev (SQE/buf) | Fsync | DATA Bufs | **T/Packed** | **T/DATA** |
| --- | --- | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch16` | A | 580,448 | 1,499.1 | `0/0` | 4,954 | 4,021 / 15,068 | 2,186 | 16,000 | — | — |
| `batch16` | B | 570,938 (−1.64%) | 1,491.1 | `0/0` | 6,475 | 3,835 / 13,361 | 2,152 | 16,000 | — | — |
| `batch16` | C | 560,259 (−3.48%) | 1,491.3 | `1/1` | 6,438 | 3,777 / 13,338 | 2,144 | 16,000 | — | — |
| `batch64` | A | 1,197,404 | 1,146.4 | `0/0` | 2,971 | 2,405 / 9,434 | 1,258 | 10,000 | — | — |
| `batch64` | B | 1,024,982 (−14.40%) | 1,146.4 | `0/0` | 2,714 | 1,783 / 9,069 | 1,319 | 10,000 | — | — |
| `batch64` | C | 1,021,656 (−14.68%) | 1,146.1 | `1/1` | 2,708 | 1,762 / 9,055 | 1,311 | 10,000 | — | — |
| `mixed` | A | 147,481 | 4,435.8 | `0/0` | 20,729 | 11,404 / 38,811 | 6,417 | 48,136 | — | — |
| `mixed` | B | 150,749 (+2.22%) | 4,226.2 | `0/0` | 20,505 | 11,376 / 37,967 | 6,288 | 47,096 | — | — |
| `mixed` | **C** | **152,479 (+3.39%)** | **3,087.0** | **`1/1`** | 20,981 | 4,881 / 11,094 | 6,162 | 27,194 | **2.558** | — |
| `c512_point_1k` | A | 194,936 | 8,520.6 | `0/0` | 17,232 | 12,637 / 123,405 | 2,282 | 128,000 | — | 1.000 |
| `c512_point_1k` | B | 200,873 (+3.05%) | 8,568.5 | `0/0` | 10,763 | 10,312 / 127,549 | 2,241 | 128,000 | — | 1.000 |
| `c512_point_1k` | **C** | **246,977 (+26.70%)** | **3,041.6** | **`1/1`** | **5,378** | 4,944 / 43,565 | 2,106 | **43,999** | **2.926** | **2.909** |

### Split Worker CPU & Stall Attribution (3-rep diagnostic means)

| Cell | Arm | Placement CPU (ms) | **Stamp CPU (ms)** | Packed Enc CPU (ms) | HOL Polls (worker-obs ms) | Extent Stalls | Alloc Busy |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `batch16` | B | 17.26 | **47.80** | 0.00 | 539.7 (10.93) | 1,367.0 | 31.3 |
| `batch16` | C | 17.42 | **47.94** | 0.00 | 567.3 (12.04) | 1,361.3 | 39.3 |
| `batch64` | B | 9.98 | **85.54** | 0.00 | 344.7 (19.11) | **2,221.3** | 11.0 |
| `batch64` | C | 10.08 | **85.70** | 0.00 | 345.3 (19.91) | **2,204.7** | 8.7 |
| `mixed` | B | 49.59 | **56.07** | 0.00 | 1,986.0 (25.05) | 1,494.7 | 172.3 |
| `mixed` | C | 50.29 | 25.92 | 15.52 | 2,030.0 (23.90) | 1,018.3 | 102.7 |
| `c512_point_1k` | B | 93.07 | **107.56** | 0.00 | 0.0 (0.00) | 3,490.7 | 4,116.0 |
| `c512_point_1k` | C | 148.76 | 0.39 | 50.06 | 14.7 (0.92) | 1,525.3 | 1,482.0 |

> **HOL metric note**: `worker_deferred_hol_blocked_wall_ns` measures wall-clock duration during which the worker observed `head_missing == true` between polls; it is not an exact measurement of producer encode latency.

## Implications for M6b (Batch Fast Path)

1. **Primary CPU target (`85.5 ms` / `89.6%` of drain CPU on `batch64`)**: `codec::stamp_deferred_data_frame_offset` running serially on the single I/O worker across every 4 KiB fragment of a multi-fragment batch. For non-packable multi-fragment batches, move fragment stamping off the single I/O worker thread (e.g., stamp using producer-side parallelism once `first_data_offset` is assigned, or precompute/batch the CRC-combine work without stalling the worker's `io_uring` loop).
2. **Secondary stall target (`2,221` extent-pending stalls on `batch64`)**: investigate whether background extent wakeups are missed/delayed on multi-fragment `FallocateOnly` batches (falling back to the 200 µs poll deadline).

## Integrity & Cleanup Verification

- Archive: `rfc040-m6a-batch-attr-z3-results.tar.gz` (SHA-256 `fd040ef0a1eef2a231d4f262271f05ddbf854cc520012d871b55d4c9d90912e4`, verified `OK` locally)
- `summary.json`: `complete: true`, `planned_runs: 36`, `completed_runs: 36`
- `remote-exit.json`: `failed: false`, `runs_started: 36`, `error: null`
- `python3 scripts/run_m6a_batch_attr_z3.py --recompute <extracted_dir> <out_dir>`: `36/36`, exact diff `0` on `runs.csv` and `summary.json`
- All 5 temporary GCP resources destroyed via `terraform destroy` and verified `[]` across `instances`, `disks`, `firewall-rules`, `networks`, `subnets`, and `routes`.
