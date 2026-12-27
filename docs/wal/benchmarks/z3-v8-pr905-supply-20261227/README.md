# RFC 041 input — V8 producer supply on Z3

Keep P4 and W512 defaults. P4 won all three C512 preparation sweeps.
At C1024, raising W512 to W1024 restored throughput in all three rounds,
but doubling concurrency again reproduced the cliff. Increasing W moves the
boundary. It also permits more outstanding work and can increase latency.

**RFC 041 should measure admission and WAL capacity independently.** This
full pipeline reached 279,596 TPS at C1024/W1024. It did not isolate the
maximum producer rate. The data justify measuring a shared sequencer first
and keeping the option to partition admission open. They do not establish
that MemTable sharding is necessary or that two lanes can sustain 400k TPS.

## Release measurements

Arithmetic means of three uninstrumented runs, same binary. C is concurrent
tasks, W the ticket window and P the preparation semaphore. CPU columns are
process CPU and estimated WAL worker CPU per measured operation. Latencies
average run percentiles. See [all observations](runs.csv).

| C/W/P | TPS | Process µs/op | Worker ns/op | Worker % | P99 ms | P99.9 ms |
|---|---:|---:|---:|---:|---:|---:|
| 512/512/2 | 188297 | 45.17 | 4807 | 90.5 | 3.926 | 5.687 |
| 512/512/4 | 269020 | 40.97 | 3303 | 88.8 | 4.299 | 5.830 |
| 512/512/8 | 239798 | 43.36 | 3653 | 87.6 | 5.588 | 7.106 |
| 512/512/16 | 202758 | 43.90 | 4280 | 86.8 | 7.472 | 9.864 |
| 1024/512/4 | 173793 | 55.38 | 4957 | 86.2 | 8.742 | 10.992 |
| 1024/1024/4 | 279596 | 40.36 | 3178 | 88.8 | 7.097 | 10.045 |
| 2048/1024/4 | 188942 | 52.26 | 4615 | 87.2 | 15.055 | 18.021 |

P8 lost 10.86% and P16 lost 24.63% relative to P4. Doubling C at W512
cost 35.40% throughput and 14.41 µs/op. Doubling C at W1024 cost 32.42%
and 11.91 µs/op. Just 1.65 and 1.44 µs/op of those differences appear on
the WAL worker. At fixed C1024 the smaller window cost 37.84% throughput
and 15.03 µs/op, of which about 13.25 µs/op was outside the worker.

## Where the queue moves

One bench run per cell. These are elapsed times in µs, including waits.
Permit and credit columns divide totals by their respective wait counts.
Sequencer values come from direct Tokio point stderr. Insert divides
memtable_insert_ns by total operations including drain. Stages can overlap
across tasks and must not be added to process CPU. See [counters](diag_counters.json).

| C/W/P | Permit | Credit | Sequencer wait | Hold | Insert | Grant to claim | Grants/batch |
|---|---:|---:|---:|---:|---:|---:|---:|
| 512/512/2 | 2589 | 0.244 | 0.47 | 1.58 | 4.06 | — | — |
| 512/512/4 | 987 | 0.241 | 1.68 | 1.77 | 4.09 | — | — |
| 512/512/8 | 375 | 0.224 | 9.09 | 2.02 | 3.99 | — | — |
| 512/512/16 | 0.243 | 0.258 | 10.95 | 2.06 | 4.11 | — | — |
| 1024/512/4 | 2582 | 2477 | 5.32 | 3.32 | 4.15 | 118.53 | 7.66 |
| 1024/1024/4 | 2819 | 0.265 | 1.87 | 1.85 | 4.12 | — | — |
| 2048/1024/4 | 5678 | 5312 | 4.97 | 3.22 | 4.26 | 166.39 | 5.06 |

The producer acquires credit before a preparation permit in
`lsm_storage/native_write.rs`. In `mvcc.rs`, direct point admission holds
`write_lock` across `admit_v8_point_put_locked`. P8 cut permit wait but raised
sequencer wait 5.4×. The sequencer mutex P99 wait bucket doubled from
32768 to 65536 ns. Insert time stayed near 4 µs. This points to contention
at serialized admission, while leaving the exact CPU split unresolved.

Only C > W generated queued grants. At C1024/W512, 322122 grants were
claimed across 329942 credit waits. At C2048/W1024 the counts were both
329943. Mean outstanding unclaimed grants after positive refill batches
were 53.83 and 58.72 respectively, both peaking at the cap of 64.
The peak alone gives no frequency of cap stalls. In `wal/v8/parallel.rs`
the future records grant latency after reacquiring the coordinator lock.
It includes both rescheduling and lock acquisition. Counter boundaries
can straddle a grant and its claim.

At fixed C1024, the Tokio worker RawMutex lock_slow self share rose from
4.01% at W1024 to 7.50% at W512. The credit future poll rose from 0.07%
to 1.37%. At C512 the same lock symbol fell from 4.00% at P4 to 3.29% at
P8 despite the higher sequencer wait. These [process perf samples](perf_self.json)
cover userspace only and aggregate different locks. They cannot assign
all extra CPU to Tokio, the grant cap or a specific mutex.

## Design implications

- At 40.36 µs/op, 16 fully occupied logical CPUs imply about 396k TPS
  before other overhead. A 550k target requires at most 29.09 µs/op on
  this host. Include producer CPU in every lane scaling comparison.
- First separate grant creation, wake, poll entry and lock acquisition.
  Count refills stopped by the cap with eligible waiters and free credit.
  Preserve FIFO, cancellation and byte limits when comparing alternatives.
- Before selecting lane ownership, measure sequencer and apply capacity
  under a controlled completion source in a separate diagnostic. Keep real
  ordered durability, recovery and PITR as acceptance gates.

## Reproduction

[Plan](plan.json) at `85d63c09da40eb2019ca4890191a8a6276623166`, no source
patch. Z3 highmem 16 highlssd, 16 CPUs, one Local SSD on /dev/nvme1n1,
ext4 rw,noatime. T12, 1 KiB V8 async point writes, 1 GiB segment, 2 s
measurement without warmup, LINK and wake offload disabled. Release order
was forward, reverse and interleaved. Seven separate bench profiles used
1/64 CPU and mutex sampling. Four extra release perf runs sampled the whole
process at 397 Hz for 1.6 s each. No perf TPS contributes to the means.

[Builds](builds.json), [host](host-metadata.json), [summary](summary.json)
and [remote exit](remote-exit.json) cover 21 + 7 + 4 successful runs.
All CSV fields recomputed, all 21 CPU stage sums matched, zero clock errors
and zero reported lost perf samples. Verified raw supply.tgz SHA-256
`8194dac6bb185241c5f08f6bc3ca44bcdc52d1e512126cb7d41ef1ee88de7371`
before teardown. The archive, checksum, runner and verification scripts are
retained off-repo under bench-results/supply-z3-20261227.

The 45-minute admission estimate was $1.95 against a $2 budget at $2.60/hour.
Provisioning started 2026-12-27 12:24:17 UTC. By 12:33:50 UTC Terraform
state was empty and separate inventory checks confirmed removal of the VM,
boot disk, SSH rule, VPC, subnet and routes. Actual billing was not measured.
