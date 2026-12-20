"""Project the two result trees onto the counters needed for replay."""
import csv
import gzip
import json
from pathlib import Path
import sys

def extract(path, name, probe):
    x = json.loads(path.read_text())['result']
    p = x['wal_pipeline']
    t = p['durability_cycle_trace']
    trace = {}
    for key, value in t.items():
        if isinstance(value, (int, float)):
            trace[key] = value
        elif isinstance(value, dict) and 'mean_ns' in value:
            trace[key] = {a: value[a] for a in ['count', 'mean_ns']}
    columns = (
        'sync_count frontier_writes commit_buffers native_async_credit_wait_ns '
        'native_preparation_wait_ns native_async_credit_wait_count native_preparation_wait_count '
        'v8_credit_grants fdatasync_ns frontier_write_ns'
    )
    keep = {k: p[k] for k in columns.split()}
    keep['wal_io_end'] = {'worker_data_buffers_completed': p['wal_io_end']['worker_data_buffers_completed']}
    keep['durability_cycle_trace'] = trace
    if probe:
        w = p['worker_critical_path']
        fields = (
            'publish_attribution_overflow_count publish_total publish_coordinator_wake '
            'publish_coordinator_lock_wait fsync_submit_syscall fsync_submit_return_to_cqe '
            'worker_ppoll_wait frontier_enqueue_to_submit fsync_enqueue_to_submit '
            'data_cqe_during_fsync_count data_cqe_during_active_durability_count '
            'publish_to_durable publish_retire_resources publish_coordinator_state_update '
            'publish_mark_durable publish_retire_guards publish_post_guards publish_unattributed'
        )
        keep['worker_critical_path'] = {k: w[k] for k in fields.split()}
    data = {'result': {'ops': x['ops'], 'measure_elapsed_ms': x['measure_elapsed_ms'], 'wal_pipeline': keep}}
    (output / (name + '.json')).write_text(json.dumps(data, indent=2) + '\n')

if __name__ == '__main__':
    old, new, output = map(Path, sys.argv[1:])
    output.mkdir()
    with open('../rfc-039-i763-z3-phase2-20261219/diagnostic.csv') as f:
        for rec in csv.DictReader(f):
            if rec['stage'] == 'fsync':
                extract(old / rec['run'] / 'result.json', rec['run'], False)
    for i in range(1, 4):
        for kind in ('cycle', 'sample'):
            name = kind + str(i)
            extract(new / name / 'result.json', name, True)
        raw = (new / f'sample{i}' / 'tickets.csv').read_bytes()
        (output / f'sample{i}.csv.gz').write_bytes(gzip.compress(raw, mtime=0))
