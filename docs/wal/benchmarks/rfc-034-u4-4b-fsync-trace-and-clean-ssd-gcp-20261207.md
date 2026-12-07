# RFC 034 U4.4b: fsync kernel trace and clean-SSD high-concurrency A/B (GCP, 2026-12-07)

Follow-up to the [U4.4 report](rfc-034-u4-4-fsync-diag-ab-gcp-20261207.md). Source commit
`8d49f65ab56086ed88dce427456f3f4c574399f3` (U4.4 bench-only `sync_fdatasync` diagnostic mode, #652).
`write-perf` SHA-256: `2d8ac1faae9b8fb3da6b7bd327915494dad3d48f80464abeb767fdd3f3e32b1a`.
Result archive (4,181,557 bytes) SHA-256: `6ab47bc2037fe6b99f9dc7579f216e81597df8ac0b994dd7f6998d83879889a7`.
All runs used a fresh VM; data and frontier I/O were `O_DIRECT`, sync was buffered (`sync_o_direct=false`),
and `wal_io_stable=true` was recorded for the runs.

## 1. SSD qualification gate

Segment, unprofiled, `num=100,000`:

| Workload | puts/s | CPU/put (us) | Syncs | wal_io_stable |
|---|---:|---:|---:|---|
| Point w=16 | 52,918.0 | 54.33 | 11,731 | true |
| Point w=32 | 66,977.6 | 72.64 | 8,855 | true |

These are in line with the earlier healthy-SSD U4.2 Segment numbers (55,561 and 66,417 puts/s), unlike the
degraded U4.4 VM (about 25-26k puts/s). The gate passes.

## 2. U4.4b bpftrace kernel attribution (Point w=1, num=20,000, diagnostic only)

Every probe recorded count=20,000. Throughput under tracing is not a performance score.

| Metric | D: io_uring ON | E: sync_fdatasync ON |
|---|---:|---:|
| Throughput (puts/s) | 6,369.7 | 8,187.0 |
| fsync_submit_syscall | 2.42 us | 6.72 us |
| fsync_submit_return_to_cqe | 32.10 us | n/a |
| fsync_submit_start_to_cqe | 34.52 us | 6.72 us |

Kernel tracepoints for arm D (io_uring fsync):

| Stage | Time |
|---|---:|
| submit -> queued to io-wq | 0.84 us |
| queued -> ext4 sync entry | 13.49 us |
| ext4 sync | 6.15 us |
| ext4 exit -> completion | 0.64 us |
| **Kernel submit -> complete** | **21.12 us** |
| User-space reap/wakeup gap (34.52 - 21.12) | ~13.4 us |

Arm E: `sys_fdatasync` 6.27 us, of which ext4 sync 5.84 us.

Interpretation: the ext4 sync itself costs about 6 us in both modes. The io_uring extra cost is split between
io-wq queue-to-execution latency (~13.5 us) and the user-space CQE reap/wakeup gap (~13.4 us).

> [!NOTE]
> Comparison boundary: `fsync_submit_start_to_cqe` ends at `fdatasync()` return in arm E but at worker CQE
> reap in arm D, so the end points differ. The kernel-only numbers above are the like-for-like comparison.
> Tracing perturbs timing; numbers are attribution only.

## 3. Clean-SSD 75-run A/B (unprofiled)

5 arms x 3 workloads x 5 counterbalanced repetitions (75 runs; `summary.json` complete=true, 75/75;
`remote-exit.json` failed=false, runs_started=75; every run record validated locally). Arms: A Segment,
B Worker-local io_uring OFF, C Worker-local fdatasync OFF, D io_uring ON (diagnostics), E fdatasync ON
(diagnostics). Run dirs: `r{1..5}-{w16-point,w32-point,w16-async_point_c16}-u4_4_{segment,wl_iouring_off,wl_fdatasync_off,wl_iouring_on,wl_fdatasync_on}`.

### Median throughput and CPU/put

| Workload | A puts/s (CPU us) | B | C | D (fsync us) | E (fsync us) |
|---|---:|---:|---:|---:|---:|
| Point w=16 | 52,908.4 (54.48) | 48,714.2 (48.53) | 52,213.4 (48.14) | 46,877.5 (48.46, 40.8) | 52,702.2 (47.64, 17.9) |
| Point w=32 | 66,149.5 (72.02) | 63,511.4 (64.34) | 64,562.8 (63.33) | 62,836.6 (64.20, 38.2) | 63,648.3 (63.15, 16.9) |
| Async C16 | 54,806.7 (53.14) | 51,780.1 (48.90) | 57,152.3 (45.66) | 51,081.6 (48.87, 41.0) | 55,879.5 (45.69, 19.8) |

### Paired per-repetition medians (wins/5)

| Workload | C vs B | C vs A | B vs A |
|---|---:|---:|---:|
| Point w=16 | +7.80% (5/5) | -1.15% (0/5) | -8.75% (0/5) |
| Point w=32 | +1.66% (5/5) | -2.71% (0/5) | -3.66% (0/5) |
| Async C16 | +9.77% (5/5) | +5.33% (3/5) | -6.98% (0/5) |

Point w=32: C vs B P99 latency changed by +10.71%.

### Per-repetition throughput (puts/s)

#### Point w=16
| Rep | A Segment | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 52,512.2 | 48,714.2 | 52,207.5 | 47,626.6 | 52,702.2 |
| 2 | 53,805.8 | 48,474.4 | 52,253.7 | 48,474.4 | 53,337.1 |
| 3 | 54,477.1 | 49,483.0 | 54,327.9 | 46,309.3 | 50,794.9 |
| 4 | 52,819.1 | 49,277.2 | 52,213.4 | 46,328.0 | 48,556.7 |
| 5 | 52,908.4 | 48,278.0 | 52,055.5 | 46,877.5 | 52,793.7 |
#### Point w=32
| Rep | A Segment | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 64,849.1 | 63,511.4 | 64,562.8 | 63,711.4 | 63,232.1 |
| 2 | 65,203.6 | 63,545.8 | 64,925.9 | 62,434.0 | 64,322.3 |
| 3 | 66,149.5 | 62,337.0 | 62,443.8 | 63,496.6 | 63,559.5 |
| 4 | 67,672.7 | 62,580.8 | 65,835.9 | 62,187.3 | 65,635.7 |
| 5 | 66,171.0 | 63,746.5 | 64,295.8 | 62,836.6 | 63,648.3 |
#### Async C16
| Rep | A Segment | B io_uring OFF | C fdatasync OFF | D io_uring ON | E fdatasync ON |
|---:|---:|---:|---:|---:|---:|
| 1 | 53,820.3 | 51,780.1 | 57,058.5 | 49,579.9 | 56,171.2 |
| 2 | 57,297.1 | 50,923.2 | 55,266.6 | 51,081.6 | 54,878.8 |
| 3 | 53,626.1 | 52,067.7 | 57,152.3 | 52,595.1 | 52,531.7 |
| 4 | 54,806.7 | 50,980.0 | 57,725.8 | 51,453.3 | 55,879.5 |
| 5 | 57,670.6 | 52,821.9 | 57,556.0 | 50,958.4 | 56,607.3 |
{(True, True, False)}

## 4. Conclusions

- Synchronous fdatasync beats Worker-local io_uring in all 15 paired comparisons on a healthy SSD, by +1.7% to +9.8%.
- Segment still leads Worker-local fdatasync on Point w=16 and w=32; Worker-local fdatasync leads on Async C16 in 3/5 reps.
- The io_uring penalty is dominated by io-wq scheduling and CQE reap/wakeup, not device sync time (hypothesis from
  one traced Point w=1 run pair; not yet confirmed at higher concurrency).

## 5. Teardown

The VM, SSH firewall rule, isolated VPC, subnet and routes were destroyed and verified absent.
