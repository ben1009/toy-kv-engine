# RFC 034 U4.4b: fsync kernel trace and clean-SSD high-concurrency A/B (GCP, 2026-12-07)

Follow-up to the [U4.4 report](rfc-034-u4-4-fsync-diag-ab-gcp-20261207.md).

## Provenance and Environment

- **Source commit**: `8d49f65ab56086ed88dce427456f3f4c574399f3` (U4.4 bench-only `sync_fdatasync` diagnostic mode, #652)
- **`write-perf` SHA-256**: `2d8ac1faae9b8fb3da6b7bd327915494dad3d48f80464abeb767fdd3f3e32b1a`
- **Local raw archive**: `bench-results/gcp-wal-u4-4b-20261207/u4-4b-results.tar.gz` (4,181,557 bytes), SHA-256 `6ab47bc2037fe6b99f9dc7579f216e81597df8ac0b994dd7f6998d83879889a7`. The transferred archive checksum passed local verification against `bench-results/gcp-wal-u4-4b-20261207/u4-4b-results.tar.gz.sha256`, and both the archive and checksum metadata are retained locally.
- **GCP VM & Storage**: `c4-standard-16-lssd` (`us-central1-b`, 16 vCPUs), image `ubuntu-2404-noble-amd64-v20261205` (Ubuntu 24.04 LTS; exact `uname -r` was not captured on the ephemeral VM), `50 GB hyperdisk-balanced` boot disk, data volume on 2 x 375 GiB NVMe Local SSDs (`/dev/nvme0n1`, `/dev/nvme1n1`) in RAID0 `/dev/md127` (512K chunk, `ext4`, `mount -o discard`), `bpftrace v0.20.2`.
- **Observed I/O metadata (all 75 runs)**: `wal_io_stable=true`, `data_o_direct=true`, `frontier_o_direct=true`, `sync_o_direct=false`, `worker_coalesce_mode=dynamic`. Per-arm settings: `segment` (`coordinator`, `io_uring`, critical-path `false`), `wl_iouring_off` (`worker_local`, `io_uring`, `false`), `wl_fdatasync_off` (`worker_local`, `sync_fdatasync`, `false`), `wl_iouring_on` (`worker_local`, `io_uring`, `true`), `wl_fdatasync_on` (`worker_local`, `sync_fdatasync`, `true`).

## 1. SSD qualification gate

Segment, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 52,918.0 | 54.33 | 11,731 | true |
| Point w=32 | 66,977.6 | 72.64 | 8,855 | true |

These match the earlier healthy-SSD U4.2 Segment numbers (55,561 and 66,417 puts/s), unlike the degraded U4.4 VM (about 25-26k puts/s). The gate passes.

## 2. U4.4b bpftrace kernel attribution (Point w=1, num=20,000, diagnostic only)

Every probe recorded `count=20,000`, `arm_d_iouring.err` and `arm_e_fdatasync.err` were both 0 bytes, and `bpftrace` reported zero dropped events. Throughput under tracing is not a performance score.

| Metric | D: io_uring ON | E: sync_fdatasync ON |
|---|---:|---:|
| Throughput (puts/s) | 6,369.7 | 8,187.0 |
| fsync_submit_syscall (D: io_uring submit only; E: full blocking fdatasync()) | 2.42 us | 6.72 us |
| fsync_submit_return_to_cqe | 32.10 us | n/a |
| fsync_submit_start_to_cqe | 34.52 us | 6.72 us |

Kernel tracepoints for arm D (`io_uring` fsync):

| Stage | Time |
|---|---:|
| submit -> queued to io-wq | 0.83 us |
| queued -> ext4 sync entry | 13.49 us |
| ext4 sync | 6.15 us |
| ext4 exit -> completion | 0.64 us |
| **Kernel submit -> complete** | **21.11 us** |
| Unattributed residual (`34.52 - 21.11` us) | 13.40 us |

Arm E: `sys_fdatasync` 6.27 us, of which `ext4` sync 5.84 us.

Interpretation: the `ext4` sync itself costs about 6 us in both modes (6.15 us vs 5.84 us). Within the kernel, `io_uring` spends ~13.49 us between `io-wq` queueing and `ext4_sync_file_enter`. The remaining `13.40 us` gap (`34.52 - 21.11`) is an **unattributed residual** combining submit-entry overhead before `io_uring_submit_req` (user-space `fsync_submit_start_to_cqe` starts before `io_uring_enter` whereas kernel `submit_to_complete` starts at `io_uring_submit_req`), kernel-completion-to-user-space-CQE-reap delay, and worker wakeup latency. Direct token-correlated attribution between `io_uring_complete` and user-space CQE reap is queued for the next trace round.

> [!NOTE]
> Comparison boundary: `fsync_submit_start_to_cqe` ends at `fdatasync()` return in arm E but at worker CQE reap in arm D, so the end points differ. The kernel-only numbers above are the like-for-like comparison. Tracing perturbs timing; numbers are attribution only.

### Trace scripts and correlation rules

- **Arm D (`io_uring`)**: Correlated `io_uring_submit_req`, `io_uring_queue_async_work`, and `io_uring_complete` on `args->req` (`opcode == 3`, `IORING_OP_FSYNC`). Because `Point w=1` has at most one in-flight `fsync` (`@inflight == 1`), `ext4_sync_file_enter` (`args->datasync == 1`) and `ext4_sync_file_exit` were paired by `tid` against the single active request.
- **Arm D correlation scope limitation**: `trace_iouring.bt` uses global `@inflight`, `@active_q`, and `@active_exit` state without filtering by target process, `io_uring` ring, or inode. This provides preliminary attribution on an otherwise-idle `Point w=1` run and cannot be extended to concurrent workloads; next-round tracing must correlate strictly by request pointer, `user_data`, process/ring, and inode.
- **Arm E (`sync_fdatasync`)**: Correlated `sys_enter_fdatasync`, `ext4_sync_file_enter` (`args->datasync == 1`), `ext4_sync_file_exit`, and `sys_exit_fdatasync` by `tid` on worker/benchmark threads.

<details>
<summary>Exact bpftrace scripts used in U4.4b (trace_iouring.bt and trace_fdatasync.bt)</summary>

```bt
// /tmp/trace_iouring.bt
BEGIN { @inflight = 0; }

tracepoint:io_uring:io_uring_submit_req /args->opcode == 3/ {
  $t = nsecs;
  @req_sub[args->req] = $t;
  @inflight = 1;
  @active_sub = $t;
  @active_req = args->req;
}

tracepoint:io_uring:io_uring_queue_async_work /args->opcode == 3/ {
  $t = nsecs;
  $s = @req_sub[args->req];
  if ($s > 0) {
    @submit_to_queue_ns = hist($t - $s);
    @submit_to_queue_stats = stats($t - $s);
    @active_q = $t;
  }
}

tracepoint:ext4:ext4_sync_file_enter /@inflight == 1 && args->datasync == 1/ {
  $t = nsecs;
  @ext4_enter[tid] = $t;
  if (@active_q > 0) {
    @queue_to_ext4_ns = hist($t - @active_q);
    @queue_to_ext4_stats = stats($t - @active_q);
    @active_q = 0;
  }
}

tracepoint:ext4:ext4_sync_file_exit /@ext4_enter[tid] > 0/ {
  $t = nsecs;
  $d = $t - @ext4_enter[tid];
  @ext4_sync_ns = hist($d);
  @ext4_sync_stats = stats($d);
  delete(@ext4_enter[tid]);
  @active_exit = $t;
}

tracepoint:io_uring:io_uring_complete /@req_sub[args->req] > 0/ {
  $t = nsecs;
  $s = @req_sub[args->req];
  @submit_to_complete_ns = hist($t - $s);
  @submit_to_complete_stats = stats($t - $s);
  if (@active_exit > 0) {
    @ext4_exit_to_complete_ns = hist($t - @active_exit);
    @ext4_exit_to_complete_stats = stats($t - @active_exit);
    @active_exit = 0;
  }
  delete(@req_sub[args->req]);
  @inflight = 0;
}

END {
  clear(@req_sub); clear(@ext4_enter); clear(@inflight);
  clear(@active_sub); clear(@active_req); clear(@active_q); clear(@active_exit);
}
```

```bt
// /tmp/trace_fdatasync.bt
tracepoint:syscalls:sys_enter_fdatasync /comm == "write-perf" || comm == "wal-io" || strncmp(comm, "wal", 3) == 0/ {
  @fd_enter[tid] = nsecs;
}

tracepoint:ext4:ext4_sync_file_enter /@fd_enter[tid] > 0 && args->datasync == 1/ {
  @ext4_enter[tid] = nsecs;
}

tracepoint:ext4:ext4_sync_file_exit /@ext4_enter[tid] > 0/ {
  $d = nsecs - @ext4_enter[tid];
  @ext4_sync_ns = hist($d);
  @ext4_sync_stats = stats($d);
  delete(@ext4_enter[tid]);
}

tracepoint:syscalls:sys_exit_fdatasync /@fd_enter[tid] > 0/ {
  $d = nsecs - @fd_enter[tid];
  @sys_fdatasync_ns = hist($d);
  @sys_fdatasync_stats = stats($d);
  delete(@fd_enter[tid]);
}

END { clear(@fd_enter); clear(@ext4_enter); }
```
</details>

## 3. Clean-SSD 75-run A/B (unprofiled)

Benchmark plan: the 3-workload high-concurrency slice (`Point w=16`, `Point w=32`, `Async C16`) of the 5-arm U4.4 design in [rfc-034-u4-4-fsync-diag-ab-gcp-20261207.md](rfc-034-u4-4-fsync-diag-ab-gcp-20261207.md), executed as suite `v8-u4-4-fsync-diag-ab-high-conc-75` (5 arms x 3 workloads x 5 counterbalanced repetitions = 75 planned runs). Verification before GCP teardown: `summary.json` reports `complete=true` with matching `runs_planned=75`, `runs_started=75`, and `runs_completed=75`; `remote-exit.json` reports `failed=false` and `runs_started=75`; and every planned run ID in the schedule was validated locally to have a successful `result.json` and matching `run-metadata.json` in its local run directory. Arms: A Segment, B Worker-local `io_uring` OFF, C Worker-local `fdatasync` OFF, D `io_uring` ON (diagnostics), E `fdatasync` ON (diagnostics). Run dirs: `r{1..5}-{w16-point,w32-point,w16-async_point_c16}-u4_4_{segment,wl_iouring_off,wl_fdatasync_off,wl_iouring_on,wl_fdatasync_on}`.

### Median throughput and CPU/put

| Workload | A puts/s (CPU us) | B | C | D (fsync us) | E (fsync us) |
|---|---:|---:|---:|---:|---:|
| Point w=16 | 52,908.4 (54.48) | 48,714.2 (48.53) | 52,213.4 (48.14) | 46,877.5 (48.46, 40.8) | 52,702.2 (47.64, 17.9) |
| Point w=32 | 66,149.5 (72.02) | 63,511.4 (64.34) | 64,562.8 (63.33) | 62,836.6 (64.20, 38.2) | 63,648.3 (63.15, 16.9) |
| Async C16 | 54,806.7 (53.14) | 51,780.1 (48.90) | 57,152.3 (45.66) | 51,081.6 (48.87, 41.0) | 55,879.5 (45.69, 19.8) |

### Median latency (ms) and sync metrics

| Workload | Arm | P50 (ms) | P95 (ms) | P99 (ms) | P99.9 (ms) | Syncs | Puts/Sync | Sync Interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Point w=16 | A Segment | 0.252 | 0.622 | 0.884 | 1.632 | 11,797 | 8.48 | 160.6 |
| Point w=16 | B io_uring OFF | 0.272 | 0.686 | 0.956 | 1.730 | 12,065 | 8.29 | 169.8 |
| Point w=16 | C fdatasync OFF | 0.245 | 0.690 | 0.949 | 1.631 | 11,869 | 8.43 | 161.2 |
| Point w=16 | D io_uring ON | 0.275 | 0.703 | 0.994 | 1.524 | 12,050 | 8.30 | 177.0 |
| Point w=16 | E fdatasync ON | 0.243 | 0.676 | 0.932 | 2.089 | 11,859 | 8.43 | 159.9 |
| Point w=32 | A Segment | 0.421 | 0.955 | 1.289 | 2.430 | 8,730 | 11.45 | 175.0 |
| Point w=32 | B io_uring OFF | 0.432 | 0.977 | 1.250 | 2.954 | 8,231 | 12.15 | 191.3 |
| Point w=32 | C fdatasync OFF | 0.415 | 1.014 | 1.359 | 3.024 | 8,466 | 11.81 | 182.1 |
| Point w=32 | D io_uring ON | 0.439 | 0.995 | 1.275 | 2.812 | 8,172 | 12.24 | 194.7 |
| Point w=32 | E fdatasync ON | 0.422 | 1.032 | 1.390 | 2.652 | 8,414 | 11.88 | 187.6 |
| Async C16 | A Segment | 0.246 | 0.604 | 0.868 | 1.667 | 12,019 | 8.32 | 151.8 |
| Async C16 | B io_uring OFF | 0.259 | 0.660 | 0.900 | 1.602 | 12,439 | 8.04 | 155.3 |
| Async C16 | C fdatasync OFF | 0.220 | 0.658 | 0.853 | 1.250 | 12,308 | 8.12 | 142.2 |
| Async C16 | D io_uring ON | 0.260 | 0.668 | 0.941 | 1.890 | 12,444 | 8.04 | 157.7 |
| Async C16 | E fdatasync ON | 0.223 | 0.656 | 0.883 | 1.289 | 12,249 | 8.16 | 145.8 |

### Paired per-repetition medians (wins/5)

Lower is better for CPU/put, P50, and P99; higher is better for throughput.

| Workload | Comparison | Throughput | CPU/put | P50 Latency | P99 Latency |
|---|---|---:|---:|---:|---:|
| Point w=16 | C vs B | +7.80% (5/5) | -1.21% (5/5) | -10.17% (5/5) | -0.51% (3/5) |
| Point w=16 | C vs A | -1.15% (0/5) | -12.66% (5/5) | -3.07% (5/5) | +7.67% (1/5) |
| Point w=16 | B vs A | -8.75% (0/5) | -11.44% (5/5) | +7.75% (0/5) | +8.22% (1/5) |
| Point w=16 | E vs D | +10.03% (5/5) | -1.87% (4/5) | -11.91% (5/5) | -7.98% (4/5) |
| Point w=16 | D vs B | -2.90% (1/5) | -0.15% (3/5) | +1.58% (0/5) | +7.31% (1/5) |
| Point w=16 | E vs C | +0.95% (3/5) | -0.90% (4/5) | -0.66% (4/5) | -2.51% (4/5) |
| Point w=32 | C vs B | +1.66% (5/5) | -1.55% (4/5) | -3.40% (5/5) | +10.71% (1/5) |
| Point w=32 | C vs A | -2.71% (0/5) | -12.12% (5/5) | -0.56% (3/5) | +9.15% (1/5) |
| Point w=32 | B vs A | -3.66% (0/5) | -11.36% (5/5) | +2.98% (0/5) | -3.74% (3/5) |
| Point w=32 | E vs D | +1.29% (4/5) | -1.76% (5/5) | -3.37% (5/5) | +9.06% (2/5) |
| Point w=32 | D vs B | -0.63% (2/5) | +0.67% (2/5) | -0.43% (3/5) | +3.01% (1/5) |
| Point w=32 | E vs C | -0.93% (1/5) | -0.29% (3/5) | +1.65% (2/5) | -0.41% (3/5) |
| Async C16 | C vs B | +9.77% (5/5) | -6.64% (5/5) | -14.46% (5/5) | -5.20% (5/5) |
| Async C16 | C vs A | +5.33% (3/5) | -14.19% (5/5) | -10.58% (5/5) | -4.43% (4/5) |
| Async C16 | B vs A | -6.98% (0/5) | -7.95% (5/5) | +6.33% (0/5) | +6.84% (2/5) |
| Async C16 | E vs D | +8.60% (4/5) | -5.97% (5/5) | -13.82% (5/5) | -8.02% (4/5) |
| Async C16 | D vs B | +0.31% (3/5) | +0.15% (2/5) | +0.40% (2/5) | +1.40% (1/5) |
| Async C16 | E vs C | -1.65% (0/5) | +0.21% (2/5) | +1.36% (0/5) | +3.61% (1/5) |

Win counts (`wins/5`) use unrounded JSON float values. Two `Point w=16` pairs appear tied at displayed rounding:
- `D vs B` throughput (`1/5` raw, `0/5` at 1-decimal display): Rep 2 raw values are `48,474.433` vs `48,474.417 puts/s` (`+0.00003%`; both display as `48,474.4`).
- `C vs A` P99 (`1/5` raw, `0/5` at 3-decimal display): Rep 1 raw values are `0.943557` vs `0.944492 ms` (`-0.10%`; both display as `0.944`).

### Critical-path diagnostics (D vs E medians)

| Workload | Arm | fsync syscall avg (p50/p95/p99 us) | ret->CQE (us) | start->CQE avg (p50/p99 us) | DATA CQE during fsync / active | data_cqe_to_apply avg (p99 us) | ppoll avg (p50/p95 us) | fp_busy | retry (us/sync) | publish_total (us) | cycle_interval (us) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Point w=16 | D | 2.0 (1.5/5.1/10.2) | 38.8 | 40.8 (28.7/196.6) | 21,075 / 37,330 | 0.14 (0.8) | 19.6 (12.3/57.3) | 137 | 0.15 | 29.3 | 176.9 |
| Point w=16 | E | 17.9 (0.9/131.1/163.8) | 0.0 | 17.9 (0.9/163.8) | 0 / 19,869 | 0.13 (0.6) | 16.7 (10.2/41.0) | 137 | 0.17 | 28.1 | 159.8 |
| Point w=32 | D | 3.3 (2.6/10.2/16.4) | 34.9 | 38.2 (24.6/196.6) | 31,085 / 51,270 | 0.16 (0.9) | 16.9 (10.2/57.3) | 183 | 0.46 | 47.2 | 194.7 |
| Point w=32 | E | 16.9 (1.0/131.1/163.8) | 0.0 | 16.9 (1.0/163.8) | 0 / 23,268 | 0.15 (0.8) | 16.3 (8.2/49.2) | 214 | 0.48 | 45.7 | 187.5 |
| Async C16 | D | 2.0 (1.5/5.1/8.2) | 39.0 | 41.0 (28.7/196.6) | 21,803 / 37,299 | 0.13 (0.6) | 18.7 (10.2/49.2) | 81 | 0.09 | 18.2 | 157.6 |
| Async C16 | E | 19.8 (0.9/131.1/163.8) | 0.0 | 19.8 (0.9/163.8) | 0 / 20,433 | 0.12 (0.6) | 17.2 (8.2/49.2) | 77 | 0.10 | 14.7 | 145.7 |

### Point w=32 P99 latency regression analysis

While synchronous `fdatasync` improves P99 latency on `Async C16` (`C vs B`: `-5.20%`, 5/5 wins) and is neutral on `Point w=16` (`C vs B`: `-0.51%`, 3/5 wins), it regresses P99 on `Point w=32` (`C vs B`: `+10.71%`, `1.359 ms` vs `1.250 ms`, 1/5 wins; `E vs D`: `+9.06%`, `1.390 ms` vs `1.275 ms`, 2/5 wins).

Two diagnostic signals point to the mechanism:
1. **Bimodal `fdatasync()` tail**: On `Point w=32` (arm E), `fdatasync()` has `p50=1.0 us` but `p95=131.1 us` and `p99=163.8 us`. During those ~5% slow calls, the single I/O worker is blocked inside `fdatasync()`.
2. **Blocked DATA CQE reaping**: In `io_uring` mode (arm D, `Point w=32`), the worker reaped `31,085` DATA CQEs concurrently while `fsync` was in flight (`data_cqe_during_fsync_count`), compared to `0` in arm E. Note that `data_cqe_to_apply` only measures reap-to-apply time *after* `fdatasync()` returns (`0.15 us` avg, `0.8 us` p99), so it does not capture how long completed DATA CQEs waited in the completion ring while the worker was blocked. Measuring DATA completion ring-wait during worker blocking is required in the next validation round.

### Per-repetition throughput (puts/s) and latency (P50 / P99 ms)

#### Point w=16

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 52,512.2 (0.253 / 0.944) | 48,714.2 (0.271 / 0.926) | 52,207.5 (0.246 / 0.944) | 47,626.6 (0.275 / 0.994) | 52,702.2 (0.244 / 0.915) |
| 2 | 53,805.8 (0.252 / 0.810) | 48,474.4 (0.272 / 1.059) | 52,253.7 (0.245 / 0.956) | 48,474.4 (0.275 / 0.961) | 53,337.1 (0.242 / 0.932) |
| 3 | 54,477.1 (0.248 / 0.832) | 49,483.0 (0.268 / 0.984) | 54,327.9 (0.237 / 0.901) | 46,309.3 (0.284 / 0.992) | 50,794.9 (0.249 / 1.016) |
| 4 | 52,819.1 (0.252 / 0.908) | 49,277.2 (0.272 / 0.929) | 52,213.4 (0.244 / 0.949) | 46,328.0 (0.275 / 1.249) | 48,556.7 (0.243 / 0.913) |
| 5 | 52,908.4 (0.254 / 0.884) | 48,278.0 (0.274 / 0.956) | 52,055.5 (0.246 / 0.951) | 46,877.5 (0.278 / 1.094) | 52,793.7 (0.242 / 0.944) |

#### Point w=32

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 64,849.1 (0.427 / 1.390) | 63,511.4 (0.432 / 1.228) | 64,562.8 (0.415 / 1.314) | 63,711.4 (0.430 / 1.265) | 63,232.1 (0.429 / 1.405) |
| 2 | 65,203.6 (0.426 / 1.298) | 63,545.8 (0.430 / 1.250) | 64,925.9 (0.415 / 1.440) | 62,434.0 (0.439 / 1.348) | 64,322.3 (0.422 / 1.332) |
| 3 | 66,149.5 (0.421 / 1.238) | 62,337.0 (0.435 / 1.321) | 62,443.8 (0.429 / 1.484) | 63,496.6 (0.431 / 1.224) | 63,559.5 (0.422 / 1.478) |
| 4 | 67,672.7 (0.417 / 1.183) | 62,580.8 (0.441 / 1.341) | 65,835.9 (0.414 / 1.291) | 62,187.3 (0.439 / 1.370) | 65,635.7 (0.413 / 1.279) |
| 5 | 66,171.0 (0.417 / 1.289) | 63,746.5 (0.430 / 1.228) | 64,295.8 (0.418 / 1.359) | 62,836.6 (0.441 / 1.275) | 63,648.3 (0.427 / 1.390) |

#### Async C16

| Rep | A Segment (puts/s \| P50 \| P99) | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 53,820.3 (0.247 / 0.998) | 51,780.1 (0.259 / 0.900) | 57,058.5 (0.220 / 0.853) | 49,579.9 (0.263 / 1.051) | 56,171.2 (0.222 / 0.883) |
| 2 | 57,297.1 (0.242 / 0.754) | 50,923.2 (0.259 / 0.954) | 55,266.6 (0.222 / 0.932) | 51,081.6 (0.260 / 0.955) | 54,878.8 (0.225 / 0.883) |
| 3 | 53,626.1 (0.247 / 0.955) | 52,067.7 (0.257 / 0.897) | 57,152.3 (0.221 / 0.875) | 52,595.1 (0.257 / 0.865) | 52,531.7 (0.232 / 1.026) |
| 4 | 54,806.7 (0.246 / 0.868) | 50,980.0 (0.261 / 0.928) | 57,725.8 (0.219 / 0.830) | 51,453.3 (0.258 / 0.941) | 55,879.5 (0.223 / 0.865) |
| 5 | 57,670.6 (0.238 / 0.811) | 52,821.9 (0.255 / 0.869) | 57,556.0 (0.220 / 0.805) | 50,958.4 (0.260 / 0.926) | 56,607.3 (0.222 / 0.834) |

## 4. Conclusions and next steps

- Synchronous `fdatasync` beats Worker-local `io_uring` in all 15 paired throughput comparisons on a healthy SSD (`+1.66%` to `+9.77%` OFF; `+1.29%` to `+10.03%` ON). Combined with the #655 `Point w=1` result (`+25.59%` vs `io_uring`, `+20.51%` vs Segment on the separate U4.4 VM), synchronous `fdatasync` preserves the Worker-local CPU efficiency advantage (`-12.12%` to `-14.19%` CPU/put vs Segment) across all tested workloads.
- Segment still leads Worker-local `fdatasync` on `Point w=16` (`-1.15%`, 0/5) and `Point w=32` (`-2.71%`, 0/5), while Worker-local `fdatasync` leads on `Async C16` (`+5.33%`, 3/5).
- Priorities going forward:
  1. **Full-workload `sync_fdatasync` validation (P0)**: Run the 3-arm unprofiled matrix (`Segment`, `Worker-local io_uring`, `Worker-local fdatasync`; 11 workloads x 3 arms x 5 reps = 165 runs covering `Point w=1/8/16/32/64/128`, `Async C32/64/128`, and `Batch 16/64`), enabling critical-path diagnostics selectively on workloads needing P99 and DATA CQE blocking-delay attribution before deciding if any hybrid `io_uring`/`fdatasync` path is needed.
  2. **Token-correlated `io_uring` attribution (P1)**: Correlate kernel `io_uring_complete` to user-space CQE reap by request token to isolate the remaining `13.40 us` residual (retaining trace scripts, correlation rules, and dropped-event counts).
  3. **Parallel tracks**: Continue **U4.3** (Publication) and **U4.6** (global allocator). Defer **Adaptive Hybrid** and **`SQPOLL`/`IOPOLL`** pending full-workload `sync_fdatasync` results.

## 5. Teardown

The VM, SSH firewall rule, isolated VPC, subnet, and routes were destroyed and verified absent.
