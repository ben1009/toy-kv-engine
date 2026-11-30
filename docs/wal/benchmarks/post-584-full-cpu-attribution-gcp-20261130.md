# Post-584 V8 WAL CPU attribution on GCP

Measured November 30, 2026 on a C4 16-vCPU host with two bundled NVMe Local SSDs in ext4 RAID0. The instrumented source was `e107cb35e6866b4f54a246f8cab4e7d0b0cd37ba`. Each run used 100,000 successful Point Puts, 1 KiB values, no compaction, Parallel WAL, Cursor Direct completion, direct FRONTIER, and 1 MiB Point extent lookahead. The scored scope here is diagnostic CPU only. No uninstrumented throughput comparison was run.

The matrix consists of three CPU attribution repetitions each at 1, 8, and 16 writers, plus one CPU profile and one accepted scheduler trace at each writer count. A 2,000 Put Point16 smoke and a 100,000 Put attribution pilot were excluded from the matrix. V8 uses explicit durability sampling every 64 operations. Cursor Direct rejects completion timelines, so the isolated attribution runner omitted that probe for V8 and verified the active I/O mode at both run boundaries.

| Metric | Point1 | Point8 | Point16 |
| --- | ---: | ---: | ---: |
| Process CPU, μs/Put | 54.87 | 42.61 | 65.44 |
| Durability entry CPU, μs/Put | 0.41 | 0.75 | 1.44 |
| Follower wait CPU, μs/Put | 0.00 | 4.63 | 13.80 |
| Driver CPU, μs/covered ticket | 20.85 | 8.54 | 9.56 |
| Follower rewait / wait returns | No wait returns | 1.80% | 38.96% |
| DATA submission lock hold CPU, μs/Put | 7.53 | 6.46 | 7.27 |
| DATA submission lock acquisition CPU, μs/Put | 0.18 | 0.52 | 0.82 |
| Scheduler wakeups/Put | 4.130 | 2.488 | 4.237 |
| Context switches out/Put | 4.130 | 2.521 | 4.322 |

CPU estimates and rewait ratios are medians of three per-run values. Entry CPU scales mean sampled acquire-entry CPU by acquire calls per Put. Follower CPU scales mean sampled wait CPU by followers entered per Put. Driver CPU divides summed sampled driver CPU by the sampled tickets covered. The DATA lock hold includes nested phases. At Point16 the largest measured child phases were credit consumption (0.87 μs/Put), worker signal (0.79), group build (0.75), and channel send (0.74). Extent ensure was 0.41 and GroupSlots lock acquisition was 0.34 μs/Put. The probes do not account for all lock hold CPU.

The initial combined perf invocation applied a 199 Hz frequency setting to the scheduler tracepoints and omitted workload events. Its CPU profiles were retained. Scheduler counts come from separate uncapped captures. Workload TIDs were derived from the root PID and scheduler fork records. Wakeups are attributed to their target TID and switch-outs to the previous TID. The parser accepted the host's pretty-printed task IDs. The accepted traces showed no lost-record markers. The trace window includes process initialization and shutdown, so the rates include those boundaries.

All nine attribution result files passed the runner validator and the three scheduler results each reported 100,000 successful Puts. The smoke, original matrix and scheduler retry archives passed SHA-256 checks after transfer. The isolated capture produced a local 12/12 validation summary rather than the stock runner's remote exit manifest.

Prioritize Durability Follower wakeups at Point16. The measured 13.80 μs/Put includes the complete sampled wait path, and the 38.96% rewait rate counts Condvar returns. An experiment that wakes followers based on ticket coverage is needed to determine the removable CPU cost.
