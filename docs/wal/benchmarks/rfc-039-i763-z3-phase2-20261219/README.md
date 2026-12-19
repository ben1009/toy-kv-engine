# V8 Native Async on Z3 · Phase 2 of [#763](https://github.com/ben1009/toy-kv-engine/issues/763)

**Peak sequential bandwidth alone does not explain the roughly 238k Point TPS plateau.**
At C512 the single SSD averaged 1,471 MiB/s over the WAL process, with 46.94 KiB
requests and queue depth 1.32. A second SSD doubled fio throughput at 48 KiB
and QD8, yet the striped WAL lost all three pairs and P99.9 rose 76%.
Even fio slowed down with periodic sync at QD2. Low-depth I/O latency and
software scheduling remain plausible limits. These runs cannot isolate either.

## Setup and accounting

- Unpatched commit `e280b76430523db4d81b9246336b2fbcf8c30bb2` on one
  z3-highmem-16-highlssd in us-east1-b. Two 3,000 GiB local NVMe devices,
  disjoint 128 GiB ext4 volumes using dm-linear and dm-striped (128 KiB
  chunks). The comparison applies to this layout.
- Direct Tokio, eight runtime threads, P16, 1 KiB values, 1 MiB lookahead.
  W=C for primary Point runs. C1, C32, Mixed and Batch64 use W128.
  Mixed uses 14+2 threads and batch size 16. Batch64 uses 16 threads.
  Fresh database per process, 128,000 puts except C1 (20,000) and
  Batch64 (640,000). Single segment, no background compaction.
- TPS covers the timed workload. Process TPS uses the whole process lifetime.
  Device metrics use process-wide diskstats deltas summed across active drives.
  Each change compares arithmetic means. Wins count higher timed TPS at
  matching repetition numbers. Tail columns compare means of run percentiles.
  Short runs limit conclusions about sustained throughput and rare stalls.

## Screening · three repetitions per arm

Fsync labels give cycle window / concurrent fsync limit. Only this comparison
uses the bench build with cycle tracing disabled. Other throughput comparisons
use non-bench Release. The [27 traced runs](diagnostic.csv) are separate.

| Workload | Control TPS | Candidate TPS | Change | Wins | Process TPS Δ | CPU/put Δ | P99 Δ | P99.9 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| writev 8 → 16 C128 | 184,020 | 186,306 | +1.24% | 2 | +1.19% | -0.14% | +0.71% | -11.31% |
| writev 8 → 16 C256 | 206,921 | 218,324 | +5.51% | 3 | +4.37% | -1.83% | +4.31% | +8.65% |
| writev 8 → 16 C512 | 228,600 | 244,757 | +7.07% | 3 | +5.38% | -4.03% | -1.57% | -0.75% |
| fsync 1/1 → 2/1 C128 | 180,139 | 180,174 | +0.02% | 2 | -0.22% | +0.55% | -0.95% | -3.12% |
| fsync 1/1 → 2/2 C128 | 180,139 | 187,327 | +3.99% | 3 | +3.31% | -1.43% | -3.96% | -1.30% |
| fsync 1/1 → 2/1 C256 | 205,109 | 205,360 | +0.12% | 2 | +0.20% | +0.08% | -4.74% | -4.44% |
| fsync 1/1 → 2/2 C256 | 205,109 | 204,180 | -0.45% | 1 | -0.12% | +0.78% | -3.23% | -6.30% |
| fsync 1/1 → 2/1 C512 | 223,626 | 214,010 | -4.30% | 0 | -3.57% | +3.07% | +10.79% | +19.25% |
| fsync 1/1 → 2/2 C512 | 223,626 | 216,291 | -3.28% | 0 | -2.55% | +2.63% | +16.86% | +17.70% |
| extent full → fallocate-only C128 | 182,793 | 175,174 | -4.17% | 0 | -3.39% | +0.10% | +0.00% | +15.39% |
| extent full → fallocate-only C256 | 207,521 | 208,908 | +0.67% | 2 | +0.46% | -0.60% | -1.97% | -3.19% |
| extent full → fallocate-only C512 | 231,781 | 229,807 | -0.85% | 1 | -0.65% | -1.14% | +0.26% | -1.60% |
| ssd 1 → 2 C128 | 185,271 | 172,501 | -6.89% | 0 | -6.27% | +2.36% | +2.66% | +5.65% |
| ssd 1 → 2 C256 | 207,377 | 190,273 | -8.25% | 0 | -6.53% | +2.00% | +0.53% | -4.61% |
| ssd 1 → 2 C512 | 235,618 | 206,711 | -12.27% | 0 | -9.85% | +4.79% | +60.62% | +76.38% |

- At C512, two concurrent fsyncs occurred in 1,893 diagnostic cycles.
  KV per sync fell from 71.87 to 43.78.
- Fallocate Only cut device bytes per put from 8,501 to 4,393 at C512
  with little throughput change.

## Independent writev follow-up · eight pairs per workload

Four AB and four BA pairs compare caps of 8 and 16 in Release.

| Workload | Control TPS | Candidate TPS | Change | Wins | Process TPS Δ | CPU/put Δ | P99 Δ | P99.9 Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| C128 | 185,091 | 189,005 | +2.11% | 7 | +1.66% | -0.06% | -1.70% | +3.39% |
| C256 | 208,581 | 218,552 | +4.78% | 7 | +3.80% | -1.36% | -2.14% | +50.15% |
| C512 | 235,822 | 246,022 | +4.33% | 7 | +3.69% | -2.56% | +3.56% | +4.54% |
| C256W128 | 199,370 | 204,508 | +2.58% | 8 | +1.72% | -0.84% | -0.08% | +3.63% |
| C512W256 | 229,041 | 238,492 | +4.13% | 8 | +3.21% | -2.50% | +5.63% | -29.90% |
| C1 | 10,254 | 9,898 | -3.47% | 2 | -3.28% | +3.05% | +4.89% | +0.52% |
| C32 | 116,019 | 116,595 | +0.50% | 6 | +0.54% | -0.09% | -0.57% | +0.40% |
| Mixed | 170,859 | 169,811 | -0.61% | 2 | -0.58% | +0.53% | +0.72% | -2.07% |
| Batch64 | 1,025,184 | 1,025,720 | +0.05% | 3 | -0.95% | +0.22% | +0.70% | -44.63% |

The C512 diagnostic recorded 24,094 vs 18,715 DATA SQEs. The trace lacks
per-request vector lengths and scan costs. The larger cap merits follow-up,
but C1 regressed and C256 repetition 2 reached 15.751 ms P99.9 with cap 16.
The C256 median run P99.9 moved from 3.037 to 2.945 ms. Keep defaults unchanged.

**Batch64 tail recurrence.** In [extra-090-writev](extra-wal.csv), repetition 4
at cap 8 reached **18.629275 ms P99.9** with P99 of 1.391478 ms. The cap 16
maximum was 3.687193 ms. This single control spike strongly affects the
−44.63% change in mean P99.9. Neither a lasting improvement nor the cause
of the earlier Batch64 spikes can be inferred from eight pairs.

## fio sequential direct writes

Single-job overwrite probes use io_uring. Zero means no periodic fdatasync.
Completion latency excludes sync latency. WAL append has a different I/O pattern.

### Single SSD screening

| SSDs | KiB | QD | fdatasync every N writes | MiB/s | IOPS | Write completion P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 1 | 0 | 179.4 | 45,928 | 29.0 |
| 1 | 4 | 32 | 0 | 1,221.6 | 312,727 | 107.0 |
| 1 | 48 | 1 | 0 | 1,487.3 | 31,730 | 36.6 |
| 1 | 48 | 2 | 0 | 2,559.4 | 54,601 | 98.1 |
| 1 | 48 | 8 | 0 | 2,560.5 | 54,623 | 344.7 |
| 1 | 48 | 32 | 0 | 2,560.5 | 54,621 | 815.1 |
| 1 | 1024 | 32 | 0 | 2,560.4 | 2,558 | 12998.0 |
| 1 | 4 | 2 | 75 | 342.5 | 87,691 | 29.2 |
| 1 | 48 | 2 | 6 | 2,558.4 | 54,579 | 60.5 |

### Paired drive comparison

| SSDs | KiB | QD | fdatasync every N writes | MiB/s | IOPS | Write completion P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 48 | 2 | 6 | 2,542.8 | 54,247 | 52.5 |
| 2 | 48 | 2 | 6 | 2,259.5 | 48,202 | 43.8 |
| 1 | 48 | 8 | 0 | 2,560.5 | 54,623 | 342.0 |
| 2 | 48 | 8 | 0 | 5,121.2 | 109,251 | 185.3 |
| 1 | 1024 | 32 | 0 | 2,560.4 | 2,558 | 12998.0 |
| 2 | 1024 | 32 | 0 | 5,119.7 | 5,117 | 6324.2 |

## Reproduction

[Capture scripts and configuration](reproduce/) include the executed Python
drivers, input plans, source commit, tool versions, binary hashes and offline
verification and analysis scripts. The single SSD fio screen precedes the
WAL stages. The paired fio runs precede the independent writev follow-up.
The 27 diagnostics use the bench build. Only fsync diagnostics enable cycle
tracing. The command builders in `screen.py` and `extra.py` specify each CLI
argument and WAL environment override, including latency sampling.

Use a clean copy of `reproduce/` on a fresh disposable benchmark host with
fio 3.36, Rust nightly-2026-12-01, Python 3, git and taskset. Clear inherited
TOYKV overrides. Prepare empty writable ext4 mounts before running.
The drivers overwrite `fio.dat` and remove their own per-run DB directories.
The original dm tables used 512-byte sectors, with A and B corresponding
to the two local NVMe devices in the order in `disks`. Adjust that file to
match verified local SSD names on the new host.

| Mount | Device mapper table |
| --- | --- |
| /mnt/p2single | `0 268435456 linear A 2048` |
| /mnt/p2dual | `0 268435456 striped 2 256 A 270532608 B 270532608` |

Both volumes used ext4 defaults with `lazy_itable_init=0,lazy_journal_init=0`.
Wait for ext4 initialization to finish. The original setup scripts that
reformatted local disks are intentionally excluded. Run from the clean copy.

```bash
set -euo pipefail
mountpoint -q /mnt/p2single
mountpoint -q /mnt/p2dual
for f in /mnt/p2{single,dual}/fio.dat results extra src phase2.{tgz,sha256} extra.{tgz,sha256}; do
  test ! -e "$f"
done
mkdir results
cp sha disks *-plan.csv *.py results/
git init -q src
git -C src fetch --depth=1 https://github.com/ben1009/toy-kv-engine.git "$(cat sha)"
git -C src checkout -q --detach FETCH_HEAD
test "$(git -C src rev-parse HEAD)" = "$(cat sha)"
(
  cd src
  for kind in release bench; do
    flags=(--no-default-features)
    if [[ "$kind" == bench ]]; then flags=(--features bench); fi
    cargo +nightly-2026-12-01 build --locked --release -p kv-engine --bin write-perf "${flags[@]}"
    cp target/release/write-perf "../$kind"
  done
)
sha256sum release bench > results/binaries.sha256
python3 screen.py
sha256sum -c phase2.sha256
python3 verify.py
python3 extra.py
sha256sum -c extra.sha256
python3 verifyextra.py
python3 analyze.py
python3 extra-analysis.py
```

For offline analysis of the original archives, check both SHA-256 digests,
extract `results/` and `extra/` alongside the scripts, and run only the two
verification and two analysis commands. Generated CSVs go in that directory.

## Data

All 297 runs were checked against schedules, metadata and exit records
after archive checksum verification. Raw archives remain local.

| Series | Runs | Means |
| --- | ---: | --- |
| [Single SSD fio](fio.csv) | 27 | [fio](fio-means.csv) |
| [WAL screening](wal.csv) | 81 | [WAL](wal-means.csv) |
| [Paired fio](extra-fio.csv) | 18 | [fio](extra-fio-means.csv) |
| [writev follow-up](extra-wal.csv) | 144 | [WAL](extra-wal-means.csv) |

Original archive SHA-256 digests

```text
0649a33df2c05dabe899008f65dbc96a7a63463ae024b0dcdd3d00af6122b2ad  phase2.tgz
24c5bbae2e5e64b1637bb263b18b9ef9aff6b21ef84728638f6f3f2e6a3da9c6  extra.tgz
```
