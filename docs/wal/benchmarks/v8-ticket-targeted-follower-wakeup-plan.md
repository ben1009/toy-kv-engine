# V8 durability follower wakeup A/B plan

Run five alternating A/B pairs for Point1, Point8, Point16, Batch16, and Batch64 with detailed diagnostics disabled (50 runs). Use 1 KiB values and the same C4 Local SSD host, WAL I/O configuration, and workload arguments for both arms.

Run three additional A/B pairs each for Point1, Point8, and Point16 with explicit durability and producer CPU sampling every 64 operations (18 runs). The diagnostic baseline is 6d56e419, which adds the #589 follower instrumentation to the pre-optimization coordinator. The candidate carries the same acquisition counters and CPU boundaries. For Cursor Direct, omit completion timeline and use explicit durability sampling.

Report Follower CPU and entry CPU per successful Put, rewaits per Condvar return, and Driver CPU per covered ticket. Legacy broadcast counters remain in the schema for historical data. Use the targeted publication, handoff, poison, and close counters for candidate notifications. Successful Condvar notifications are distinct from scheduler wakeups.

Targets for Point16 are at least 25% lower Follower CPU, at most 10% rewaits, at least 5% lower process CPU per Put, and at least 3% higher throughput. Compare Driver CPU and Point1 and Batch regressions before accepting the change.
