# MVCC publication signal GCP acceptance

On 2026-11-30, PR [#583](https://github.com/ben1009/toy-kv-engine/pull/583) passed the Point16 performance gates for publication-owned signals with lazy allocation.

- Baseline: `99b75ac0f21012836b861bd48fe41673ebfd45e5`
- Candidate: `b7a3007d7f2bcbe41fc7afbea6a89d435582b491`
- Source patch SHA-256: `3e5efcea5b876b79733fa475fb1d568a4d26ceab172efc8a90c6bbb1df8e0351`

Both revisions ran on the same c4-standard-16-lssd host with two Local SSDs in RAID0. Each run used 100,000 puts of 1,024 bytes, V8 Parallel WAL with PITR, no compaction, a 1 MiB target SST size, latency sampling every 100 operations, and diagnostics disabled. Order alternated AB/BA within each workload.

| Workload | Pairs | CPU/Put | Throughput | P99 |
| --- | ---: | ---: | ---: | ---: |
| Point16 | 5 | -0.03% | -0.34% | -13.21% |
| Point8 | 5 | -1.07% | -1.05% | -7.00% |
| Point1 | 3 | +0.71% | -0.92% | -7.05% |
| Batch16 | 3 | +0.97% | +0.78% | -10.09% |

Values are medians of the per-pair percentage changes from baseline to candidate. Point16 stayed within the +2% CPU/Put and -2% throughput limits. P99 improved in three of five Point16 pairs.

All 32 runs completed and passed local result and metadata validation. DATA and FRONTIER used O_DIRECT, and the sync descriptor used buffered I/O throughout. The verified archive is retained locally under `bench-results/gcp-mvcc-signal-20261130` with SHA-256 `dd491c2eb9f0ce0a8fa7e9f899d43748f9e7f6b7846e7c90be623e90f1403a45`. The VM, boot disk, temporary SSH rule, VPC, subnet, and route were verified absent after cleanup.
