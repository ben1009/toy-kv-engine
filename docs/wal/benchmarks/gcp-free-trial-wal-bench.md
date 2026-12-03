# GCP Free Trial WAL benchmark runner

`scripts/gcp-free-trial-wal-bench.py` provisions a disposable
`c4-standard-8-lssd` VM by default, mounts its instance-local Local SSD, builds
one pinned toy-kv-engine commit, and runs the V4/V7/V8 batch64 matrix with 1, 4,
and 8 writers by default. Pass `--writers` to select a unique subset of the
supported counts (1, 2, 4, 8, 16). The optional 16-vCPU mode uses
`c4-standard-16-lssd`, verifies both bundled Local SSDs, and stripes them as
RAID0 for the full RFC 026 matrix. It collects the raw JSON, stderr, commands,
host metadata, and summary before deleting the VM.

The matrix has 36 runs: for each writer count, it runs two reversed six-run
blocks (`V4, V7, V8, V8, V7, V4` and `V8, V7, V4, V4, V7, V8`). V4 uses
ordinary V4 WAL; V7 and V8 use PITR WAL. Each run uses 750,000 writes by
default, 1 KiB values, and 64-entry batches. `--writers` changes the selected
writer counts; the plan contains 12 runs per writer. The two blocks reduce
order bias; the output is a same-VM capture, not a storage-state-qualified
V7/V8 comparison.

For the full RFC 026 matrix, `--full-rfc026-matrix` selects point, batch8,
batch16, and batch64 workloads; V4 Parallel, V7 Parallel, V8 Parallel, and V8
Leader arms; and four counterbalanced repetitions. Without `--writers`, this
mode schedules all 320 runs for counts 1/2/4/8/16; explicitly passing
`--writers` selects a subset. The 16-vCPU shape bundles two NVMe Local SSDs; the
guest verifies both blank, unmounted devices, assembles
them into RAID0, and formats only that verified array. The full-matrix mode is
intended for a 16-vCPU VM and produces a same-host result, not a cross-machine
or storage-state-qualified performance claim.

For a reusable general-purpose GCP test host managed with Terraform, see the
[GCP test environment setup](../../../infra/gcp/test-environment/README.md). The
WAL benchmark runner remains focused on creating and collecting disposable WAL
benchmark VMs.

## Free Trial and safety limits

The runner never changes billing, enables APIs, adjusts quotas, or requests
quota increases. Verify the active `gcloud` identity before provisioning.
Use the operator’s Billing Overview confirmation that the selected project is
attached to a **Free Trial** billing account. Reuse that confirmation during
the active session when the project, billing account, and billing status
remain the same. Request a new confirmation when none applies or those
details may have changed. Pass `--confirm-free-trial` only with an applicable
confirmation. The CLI cannot distinguish a Free Trial account from a paid
account reliably.

Before creating any VM or firewall rule, the read-only preflight checks:

- the selected project is active, and its read-only Compute Engine and Cloud
  Quotas requests succeed; these calls verify API availability directly, so
  preflight does not depend on the separate Service Usage API;
- the requested zone is up and exposes the selected C4 Local SSD machine type
  with its expected vCPU count and bundled NVMe Local SSD count, using the API's
  `bundledLocalSsds.partitionCount` and `defaultInterface` fields; it provides
  375 GiB (`c4-standard-8-lssd`) or 750 GiB (`c4-standard-16-lssd`), checked
  again on the guest before formatting;
- a ready Ubuntu 24.04 boot image is resolved and pinned by image name for the
  VM creation;
- C4 CPU and applicable Local SSD quota limits cover the new VM after
  accounting for existing instances in the region (family-scoped quota counts
  C4 use; legacy regional quota counts all Local SSD use, including optional
  `SCRATCH` disk attachments on other machine families);
- at least one regional VM instance quota and one ephemeral external IPv4
  address quota remain;
- at least 50 GB of regional `HDB-TOTAL-GB` quota remains for the C4 boot disk,
  using the Cloud Quotas limit and an inventory of existing Hyperdisk Balanced
  and Balanced High Availability disks (the latter consume quota at twice their
  size); at least one global firewall quota remains, and any applicable
  `CPUS_ALL_REGIONS` quota has room.

The Hyperdisk boot disk explicitly uses the quota-exempt baseline of 3,000 IOPS
and 140 MiB/s, so no additional performance quota is needed. The WAL workload
uses Local SSD storage.

If quota data, dimensions, or machine-type metadata are missing, the runner
fails closed. Existing C4 reservations in the region also stop preflight because
their quota consumption needs separate accounting. GCP does not expose a
read-only guarantee of currently free host
capacity. A passing check confirms zone support and quota headroom, but instance
creation can still fail if the zone is depleted or Free Trial access is
restricted. The runner does not retry by changing zones or billing state.

Provisioning requires an explicit IPv4 CIDR no broader than `/24` for SSH (a
single public IP as `/32` is preferred). The runner audits project firewall
rules and global and regional effective firewall policies before creating the
VM or firewall rule. It refuses to proceed if an applicable SSH allow rule
permits a broader source, and repeats the audit immediately before opening each
SSH command or streamed-file connection. This requires `compute.firewalls.list`,
`compute.networks.getEffectiveFirewalls`, and
`compute.networks.getRegionEffectiveFirewalls`; default networks with a
target-all `0.0.0.0/0` SSH rule must be narrowed or replaced with an isolated
VPC first. The audit is a point-in-time check: a project or organization actor
with firewall-policy permissions could change the effective policy after a
check. Do not run while another actor is changing firewall policy; use a
dedicated network or an enforced policy when concurrent policy changes cannot
be ruled out.

For the active Free Trial benchmark project, the default VPC's broad SSH allow
rule is a known, recurring condition. Do not use or modify that shared VPC rule,
and do not repeat this known finding as a per-run failure. Start WAL benchmark
runs on a temporary isolated VPC and regional subnet provisioned with
Terraform, including the default internet-egress route. Keep its Terraform state
outside the repository. After creation, audit the isolated network's effective
firewall policy, then run the benchmark runner's `--preflight-only` with the
same network, subnet, machine, runtime, and cost arguments as the real run.
Only the runner's temporary SSH rule should admit inbound SSH, restricted to
the supplied source CIDR (prefer `/32`).
The VM blocks project-wide SSH keys, has no service account, and receives a
temporary firewall rule targeted only at its unique network tag; the rule is
removed during teardown. The VM has a server-side maximum runtime (default 180
minutes; the allowed range is 60–180 minutes) with automatic deletion, a 50 GB
auto-delete Hyperdisk Balanced boot disk, and bundled Local SSDs from the
`-lssd` machine type. The runner verifies the expected Local SSD identifiers
and checks each device is sufficiently large, unmounted, and free of filesystem
signatures before formatting. It refuses to guess devices by size or format
any other disk.

Local SSD data is ephemeral. Results are copied back to the local results
directory before VM deletion. Collection requires a previously verified SSH
connection and repeats the firewall audit before every transfer. Failures
before SSH is established proceed directly to cleanup. `bench-results/` is
ignored by Git. If a benchmark was attempted or remote execution is uncertain
and its complete result set is not verified locally, the runner preserves the
VM and temporary SSH firewall rule for recovery instead of deleting the only
remaining copy. Keep the isolated VPC, subnet, route, and Terraform state too;
do not run `terraform destroy` while the VM may contain uncollected results.
The runner writes reconnect instructions and retains its SSH key when possible.
The VM's server-side deletion deadline remains the maximum lifetime, so recover
the results before it expires.

Collection is complete only when the archive checksum passes, `summary.json`
reports `complete: true` and matching planned/completed run counts, the remote
exit record reports all planned runs, and each completed run has both
`result.json` and `run-metadata.json` locally. After these checks pass, the
runner can delete the VM and temporary SSH rule. Then destroy the isolated
Terraform network and verify every cloud resource is absent. If result
collection or local lifecycle recording fails, the runner records the issue
and leaves the environment available until recovery or the server-side
deadline. A force-kill or host failure can still interrupt local bookkeeping;
the lifecycle record contains resource names for recovery. Before retrying, the
runner refuses to provision while any non-terminated `walbench-*` VM remains in
the project, preventing an interrupted benchmark from silently creating a
second VM.

## Requirements and preflight

Install the Google Cloud CLI, its beta component, and authenticate it. For
component-managed CLI installs, add beta with `gcloud components install beta`.
The project must already
have `compute.googleapis.com` and `cloudquotas.googleapis.com` enabled. The
runner uses `gcloud beta compute instances create` to set a server-enforced
delete deadline; its preflight checks that the installed CLI exposes the
required flags. Local `ssh` and `ssh-keygen` are also required for a
full run. Use an existing VPC network with outbound internet access and
permissions to create/delete a VM and temporary firewall rule. For a
custom-mode VPC, pass `--subnet SUBNETWORK_NAME`; preflight verifies that the
subnetwork belongs to the selected network and requested region.

The active identity needs read access to the project, quota and Compute Engine
inventory; access to C4 machine types and the Ubuntu image;
and permission to create/delete the VM and boot disk, create/delete the
temporary firewall rule, use the selected network/subnetwork, and read VM
guest attributes. Applicable IAM permission names include
`resourcemanager.projects.get`, `cloudquotas.quotas.get`,
`compute.projects.get`, `compute.zones.get`,
`compute.regions.get`, `compute.machineTypes.get`, `compute.images.get`,
`compute.images.useReadOnly`, `compute.networks.get`,
`compute.subnetworks.get`, `compute.instances.list`,
`compute.instances.create`, `compute.instances.get`,
`compute.instances.getGuestAttributes`, `compute.instances.delete`,
`compute.disks.list`, `compute.disks.create`, `compute.disks.delete`, `compute.networks.use`,
`compute.subnetworks.use`, `compute.reservations.list`,
`compute.firewalls.list`, `compute.networks.getEffectiveFirewalls`,
`compute.networks.getRegionEffectiveFirewalls`, `compute.firewalls.create`, and
`compute.firewalls.delete`, `compute.globalOperations.get`,
`compute.regionOperations.get`, and `compute.zoneOperations.get`. Project policies can require additional
permissions. Use a least-privilege custom role or
existing roles that grant these operations; the runner itself never grants
roles or enables APIs.

First run a read-only preflight. This does not create any cloud resources and
does not need the Free Trial attestation:

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone us-central1-a \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --preflight-only
```

With an applicable Free Trial confirmation, choose your
current public IPv4 CIDR and run the benchmark. `--ssh-source-range auto` resolves
the current public IPv4 as a `/32` through `https://api.ipify.org`; this sends
the caller's public IP to that lookup service. The HTTPS lookup and SSH
connection must use the same public IPv4 egress address. If they use different
routes (for example, HTTPS goes through a proxy while SSH connects directly),
verify the SSH client's egress separately and pass its current CIDR with
`--skip-ssh-egress-check`. For explicit CIDRs, preflight and launch otherwise use
the same public IPv4 lookup and stop before VM creation on a mismatch. Use the
skip flag with a freshly verified explicit CIDR if the lookup is unavailable or
you do not want to send your public IP to the lookup service:

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone us-central1-a \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --ssh-source-range auto \
  --estimated-hourly-cost-usd YOUR_CURRENT_ESTIMATE \
  --max-estimated-spend-usd YOUR_SPEND_CEILING \
  --confirm-free-trial
```

Each invocation reserves its results directory. If you pass `--results-dir`
to a standalone `--preflight-only` invocation and then to the real run, use two
different directories. Omitting the option lets the runner choose a fresh
timestamped directory each time.

To run the full counterbalanced RFC 026 matrix on a 16-vCPU machine with the
16-writer case included:

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone us-east1-b \
  --machine-type c4-standard-16-lssd \
  --writers 1 2 4 8 16 \
  --full-rfc026-matrix \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --network YOUR_ISOLATED_VPC \
  --subnet YOUR_SUBNET \
  --ssh-source-range 203.0.113.10/32 \
  --estimated-hourly-cost-usd YOUR_CURRENT_ESTIMATE \
  --max-estimated-spend-usd YOUR_SPEND_CEILING \
  --confirm-free-trial
```

The 16-vCPU shape uses two bundled Local SSDs in a guest RAID0. Preflight checks
that the project has quota for all 16 C4 vCPUs and 750 GB of C4 Local SSD before
creating a VM. This does not reserve zone capacity or guarantee that a host is
currently available.

For diagnostic CPU attribution of the small-ticket gap, use the profiling suite
instead of the scored matrix:

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone us-central1-a \
  --machine-type c4-standard-16-lssd \
  --v8-small-ticket-profile \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --ssh-source-range 203.0.113.10/32 \
  --estimated-hourly-cost-usd YOUR_CURRENT_ESTIMATE \
  --max-estimated-spend-usd YOUR_SPEND_CEILING \
  --max-runtime-minutes 60 \
  --keep-vm-after-run \
  --confirm-free-trial
```

The default profiling plan has 28 instrumented runs: V7/V8 Parallel for point,
batch8, batch16, and batch64 at 1/8/16 writers, plus V8 Leader for each
single-writer workload. Point runs attempt `perf record` at 199 Hz with DWARF
stacks; every run enables the write-perf Hotpath report with 10% timing
sampling. The VM installs GCP profiling tools, saves per-run stderr,
JSON, pipeline counters, and perf reports/data, then follows the same automatic
teardown path. Profiling overhead changes throughput and latency, so these
captures are for attribution only and must not be compared with uninstrumented
matrix scores. If `perf` is missing, the runner collects the engine profile
alone. A failed recording with no benchmark JSON may retry without perf within
the original cell budget. Version probe failures are saved in `perf-version.txt`
and do not abort the suite.
After a complete result set is copied and verified, the runner deletes its VM
and temporary SSH firewall rule by default. If a benchmark was attempted but
the local result set is incomplete or unverified, it retains the VM and
firewall for recovery. `--keep-vm-after-run` also retains both after a
verified result set is collected, regardless of the runner's final status,
until the server-side VM deadline; the private reconnect key is saved in the
results directory with mode `0600`. Any retained VM is still automatically
deleted at that deadline.

For targeted V7/V8 hot-mutex attribution, use the 10-run `--v8-mutex-diagnostic`
suite. It runs five counterbalanced pairs at 16 writers, 100,000 one-kilobyte
Point puts, on one host and one release binary. The V8 arm uses the current
Point-only 1 MiB extent lookahead and Direct FRONTIER candidate; V7 is the
parallel-I/O reference. Both arms enable the same per-thread sampling interval
for the instrumented call sites:

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone us-east1-b \
  --machine-type c4-standard-16-lssd \
  --v8-mutex-diagnostic \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --network YOUR_ISOLATED_VPC \
  --subnet YOUR_SUBNET \
  --ssh-source-range YOUR_PUBLIC_IPV4/32 \
  --estimated-hourly-cost-usd YOUR_CURRENT_ESTIMATE \
  --max-estimated-spend-usd 2.00 \
  --max-runtime-minutes 60 \
  --confirm-free-trial
```

The report includes exact acquisition counts for instrumented call sites.
Wait/hold timings and contention are sampled every 64th acquisition by default;
scaled totals and contention counts are estimates. Percentiles are upper bounds
from log2 nanosecond buckets, not exact quantiles. Compare Resource Ledger and
MVCC publication between versions, and treat V8 extent-state/preparation locks
as V8-only measurements. This suite is diagnostic: its instrumented throughput
and latency are not unprofiled performance scores. It leaves WAL protocol and
Coordinator Mutex behavior unchanged.

For the same-host V7/V8 Point buffer-preallocation comparison, use
`--v7-v8-point-preallocation-ab`:

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone YOUR_C4_ZONE \
  --machine-type c4-standard-16-lssd \
  --v7-v8-point-preallocation-ab \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --network YOUR_ISOLATED_VPC \
  --subnet YOUR_SUBNET \
  --ssh-source-range YOUR_PUBLIC_IPV4/32 \
  --estimated-hourly-cost-usd YOUR_CURRENT_ESTIMATE \
  --max-estimated-spend-usd 2.00 \
  --max-runtime-minutes 60 \
  --confirm-free-trial
```

This fixed plan runs 55 score cases on one C4 Local SSD host with one release
binary: Point1/8/16 each compare V7 Parallel, V8 preallocation off, and V8
preallocation on in five counterbalanced repetitions (45 runs), followed by
five paired Batch64 V8 off/on regression checks (10 runs). V8 keeps Cursor
progress, Direct Completion, Direct FRONTIER, dynamic coalescing, and 1 MiB
Point-only lookahead fixed across arms. Batch64 must record zero Point buffer
preallocation attempts in both arms. The validator requires the enabled Point
arm to report actual preallocation hits, verifies every run's result and
metadata, and rejects incomplete archives before cleanup. The user-requested
local SSD screening is skipped; this suite is the same-host GCP comparison.

For the C1/C2 Point resource-retirement comparison, use
`--v8-point-resource-retirement-ab`. It runs Point8 and Point16 plus a Batch64
guardrail in five counterbalanced repetitions. The three same-binary modes are
per-ticket retirement (0), detached Point-prefix retirement (1), and batched
retirement (2). Cursor, Direct Completion, Direct FRONTIER, dynamic coalescing,
and 1 MiB Point lookahead stay fixed. Runtime counters must prove that modes 1
and 2 detached a Point prefix and that mode 2 actually used batch retirement;
Batch64 must stay outside the Point-only path. The archive validator checks all
45 planned runs, their result and metadata pairs, and the environment switch
before the VM or isolated network is removed.

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone YOUR_C4_ZONE \
  --machine-type c4-standard-16-lssd \
  --v8-point-resource-retirement-ab \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --network YOUR_ISOLATED_VPC \
  --subnet YOUR_SUBNET \
  --ssh-source-range YOUR_PUBLIC_IPV4/32 \
  --estimated-hourly-cost-usd YOUR_CURRENT_ESTIMATE \
  --max-estimated-spend-usd 2.00 \
  --max-runtime-minutes 60 \
  --confirm-free-trial
```

Replace the example commit, CIDR, and cost values. Use a full 40-character
commit SHA. The two cost arguments are mandatory for a full run: look up
current pricing for the selected region and estimate the VM, Local SSD, boot
disk, external IP, and expected egress. The runner refuses to start if that
estimate multiplied by the maximum VM runtime exceeds the supplied ceiling.
This is a local guard based on operator input, not a Google Cloud billing cap;
it cannot constrain unmodeled charges. It never switches the account to Paid.

The default result directory is `bench-results/gcp-wal-<UTC timestamp>`; pass
`--results-dir` to choose another local path. The path must not already exist;
the runner reserves it atomically and refuses to share it with another run.
`--num` changes writes per run
(it must be at least 64). `--max-runtime-minutes` accepts 60–180 minutes and
sets the VM auto-delete deadline. The runner exits before creating resources
when quota or machine support cannot be verified.

The runner enables guest attributes and obtains the VM's SSH host keys from
the Compute Engine API before connecting. SSH commands and file streams use strict host-key
checking against that API response. The runner polls guest attributes at a
bounded rate. See [guest attributes and SSH
host-key verification](https://docs.cloud.google.com/compute/docs/metadata/manage-guest-attributes).

## Scoring V8 Point candidates

For candidate A/B runs with 1 MiB Point Lookahead, use one binary and apply the
same I/O, coalescing and latency sampling settings in both arms. Set
`TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS=0` in the remote `write-perf`
environment. Bench builds enable those counters when the variable is absent.
In each result, verify that
`sliding_extent_preparation.extent_policy_scan_diagnostics_enabled` is `false`
at both `result.wal_pipeline.wal_io_start` and `result.wal_pipeline.wal_io_end`.
Capture CPU attribution, sync diagnostics, and completion timelines in separate
runs from the scores.

The [V8 Point Progress Ring plan](../../../rfcs/027-v8-point-progress-ring.md#8-performance-gates-and-stop-rules)
describes the candidate's proposed Point1, Point8, Point16 and Batch64 test
after prototype and recovery verification.

For the E3 Cursor coalescing ready-prefix target comparison, use
`--v8-cursor-coalescing-ready-target-ab`. The fixed 60-run plan compares
Dynamic, Target8, and Target12 at Point1, Point8, Point16, and Batch64/16, with
five counterbalanced repetitions. Stage A buffer preallocation is enabled for
Point runs and disabled for Batch64. Detailed tracing and diagnostics stay off.
The runner validates the configured target in both WAL snapshots and checks
the target-hit counter delta for every run; Dynamic and Point1 target-hit
deltas must be zero. The summary reports target hits relative to sync count,
paired throughput, CPU/Put, p99, sync count, and puts/sync. Target8/12 remain
bench-only settings; this suite does not change runtime defaults.

```bash
python3 scripts/gcp-free-trial-wal-bench.py \
  --project YOUR_PROJECT_ID \
  --zone YOUR_C4_ZONE \
  --machine-type c4-standard-16-lssd \
  --v8-cursor-coalescing-ready-target-ab \
  --commit 0123456789abcdef0123456789abcdef01234567 \
  --network YOUR_ISOLATED_VPC \
  --subnet YOUR_SUBNET \
  --ssh-source-range YOUR_PUBLIC_IPV4/32 \
  --estimated-hourly-cost-usd YOUR_CURRENT_ESTIMATE \
  --max-estimated-spend-usd 2.00 \
  --max-runtime-minutes 60 \
  --confirm-free-trial
```

## Collected artifacts

The local result directory includes the preflight quota report, GCP command
log, VM identity and termination deadline, remote session log, collected
Local SSD contents, build SHA/toolchain, benchmark plan, each run's command,
raw JSON and stderr, 100 ms timeline captures when supported by the benchmark,
`summary.tsv`, `comparison.tsv` (per-writer V4/V7/V8 medians and throughput,
p99, and CPU percentage deltas against V4),
`summary.json`, and lifecycle/cleanup status. A comparison is descriptive for
this capture only; it does not assert that the device stayed in one storage
state. A nonzero benchmark exit still triggers artifact collection. If the
benchmark ran or its remote outcome is uncertain and results are incomplete or
unverified locally, the runner retains the VM and temporary firewall rule for
recovery and returns a nonzero status. Do not destroy the Terraform network or
state until the complete result set has been copied and verified. Cleanup is
safe after the archive checksum, run counts, remote exit record, and per-run
files have all been verified locally.

The November 6, 2026 capture and sanitized per-run results are documented in the
[GCP benchmark results report](gcp-free-trial-wal-bench-20261106-results.md).
It includes the completed 320-run 16-vCPU RFC matrix, the 36-run 8-vCPU
batch64 comparison, and the six-case PITR catch-up check. These are exploratory
same-host results and are not device-state-qualified RFC performance results.

## Offline validation

CI runs the runner tests without cloud credentials or provisioning resources:

```bash
bash -n scripts/gcp-free-trial-wal-bench-remote.sh
python3 -m unittest discover -s scripts -p test_gcp_free_trial_wal_bench.py
```

The tests cover API-shaped preflight responses, quota accounting, failure
cleanup, and successful and partial matrix summary generation.

## Cloud references

- [C4 machine types](https://docs.cloud.google.com/compute/docs/general-purpose-machines)
- [Machine-type Local SSD metadata](https://docs.cloud.google.com/compute/docs/reference/rest/v1/machineTypes)
- [Local SSD quotas](https://docs.cloud.google.com/compute/resource-usage)
- [Linux Local SSD device names and formatting](https://docs.cloud.google.com/compute/docs/disks/add-local-ssd)
- [Automatically limit VM runtime](https://docs.cloud.google.com/compute/docs/instances/limit-vm-runtime)
- [Google Cloud Free Trial FAQs](https://cloud.google.com/signup-faqs)
