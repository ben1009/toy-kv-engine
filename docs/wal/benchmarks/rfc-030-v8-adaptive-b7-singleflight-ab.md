# RFC 030 B7 Adaptive activation single-flight A/B

## Result

Both B7 Adaptive arms met the short-burst guardrail against the same-host Worker control. B7 Cold was **−0.52%** and B7 Warm was **+6.38%**. Against the corresponding B6 build, B7 Cold was **−0.53%** and B7 Warm was **+2.31%**. The paired ranges crossed zero widely for both comparisons, so the experiment establishes guardrail results for this workload and leaves the isolated throughput gain uncertain.

## Method

One GCP `c4-standard-16-lssd` VM in `us-central1-c` ran both builds on ext4 over two NVMe Local SSDs in RAID0. The B6 baseline was `58a5fb9e86ed87eff8a6338cf064bb5c9bd4188a` from PR #607. The B7 candidate was `0bbd404124eb3824f30505d242c2abcc705200c2` from PR #608. Both used Rust release builds with the `bench` feature and the V8 candidate profile. The guest constructed B7 from the verified B6 archive using the exact source diff. The patch SHA-256 was `85e3bbf43ed3dae4fbaf40d662e8c7b7cbc3b4745b23ff8f84bfbe82dbf979cb`. The patched file matched the B7 commit's SHA-256.

Ten interleaved trials each contained Worker from the B6 build, B6 Cold Adaptive, B7 Cold Adaptive, B6 Warm Adaptive, and B7 Warm Adaptive. Every scored run used a fresh database, eight writers, and four Batch64 calls per writer. The harness asserted the effective backend at every invocation. At release, Cold was in `SoloIdle` without a Worker and Warm was in `SoloIdle` with an initialized Worker.

Eight additional runs, two for each Adaptive case, captured activation diagnostics independently of the 50 scored runs. Diagnostics were off during scoring.

## Scored runs

Rates and CPU costs are per-arm medians. Throughput changes are medians of within-trial ratios.

| Arm | Burst puts/s | vs Worker | Initial Point1 CPU/put |
|---|---:|---:|---:|
| Worker | 212,072 | baseline | 52.32 µs |
| B6 Cold | 202,199 | +0.02% | 22.39 µs |
| B7 Cold | 209,361 | −0.52% | 22.49 µs |
| B6 Warm | 205,456 | +0.53% | 22.27 µs |
| B7 Warm | 224,411 | +6.38% | 22.37 µs |

| B7 vs corresponding B6 arm | Paired throughput change | Paired range | Median writer first completion | Median writer fourth completion | Last writer fourth completion |
|---|---:|---:|---:|---:|---:|
| Cold | −0.53% | −15.55% to +39.44% | +0.174 ms | +0.536 ms | +0.053 ms |
| Warm | +2.31% | −40.99% to +28.73% | −0.235 ms | −0.206 ms | −0.238 ms |

Completion times use the start gate as their origin. The per-run writer median summarizes all eight writers before paired changes are calculated. B7 met the 25 µs initial Point1 CPU guardrail in both arms. The 10,000-put recovery reached 95% in 9/10 B7 Cold runs and 7/10 B7 Warm runs, compared with 10/10 and 9/10 on B6. Steady Point16 and Batch64 were outside this experiment.

## Independent diagnostics

All ranges reflect two runs per arm. First DATA group timing is userspace Worker acceptance. B6 mutex waits and B7 condition-variable waits use different boundaries.

| Arm | Activation to Parallel admission | Activation to first DATA group |
|---|---:|---:|
| B6 Cold | 182–213 µs | 447–456 µs |
| B7 Cold | 209–213 µs | 478–507 µs |
| B6 Warm | 62–153 µs | 340–404 µs |
| B7 Warm | 42–177 µs | 326–574 µs |

The first DATA group timing did not consistently improve in these traces. The scored Warm writer completion times improved, while Cold completion and throughput results showed no similar pattern.

## Verification

The retained `b7-singleflight.tar.gz` has SHA-256
`625838abbff0f332214de6a7c2d80a1cde6bae10fccb4fdc9de6fcbd30265979`.
The archive checksum, run plan, completion summaries, and all 58
result/metadata pairs passed local verification using the patch-bundle runner.

Cloud inventory confirmed removal of the VM, boot disk, temporary SSH rule,
egress route, subnet, and VPC.
