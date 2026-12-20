from capture import ROOT, PLAN, digest, Path, json, csv
if not __debug__:
    raise RuntimeError('Run without -O so validation is enabled')
EXPECTED_TICKET_KEYS = (
    'credit admit enqueue accept submit returned cqe ready seal frontier '
    'frontier_seen sync sync_seen publish wake poll resume'
).split()
def read(path):
    return json.loads((ROOT/path).read_text())
assert read('plan.json')==PLAN
assert read('summary.json')==dict(complete=True,planned_runs=len(PLAN),completed_runs=len(PLAN))
assert read('remote-exit.json')==dict(failed=False,runs_started=len(PLAN))
sha=Path('sha').read_text().strip()
assert sha==(ROOT/'sha').read_text().strip()
hashes={line.split()[1]:line.split()[0] for line in (ROOT/'binaries.sha256').read_text().splitlines()}
assert hashes['results/probe.patch']==digest(ROOT/'probe.patch')
for name in PLAN:
    m=read(name+'/run-metadata.json')
    sample=name.startswith('sample')
    assert m['run_id']==name and m['sha']==sha and m['exit']==0 and m['disk_delta'][1]>0
    assert m['binary']==hashes['sample' if sample else 'probe']
    assert m['patch']==(hashes['results/probe.patch'] if sample else None)
    result=read(name+'/result.json')
    assert result['result']['ops']==49152 and result['result']['ops_per_sec']>0
    p=result['result']['wal_pipeline']
    assert p['wal_io_end']['worker_data_writev_max_iovecs']==8
    assert p['wal_io_end']['worker_data_buffers_completed']==49152
    if sample:
        with (ROOT / name / 'tickets.csv').open() as f:
            reader = csv.DictReader(f)
            assert reader.fieldnames == ['ticket', *EXPECTED_TICKET_KEYS]
            records = list(reader)
        assert [int(r['ticket']) for r in records] == list(range(3, 49152, 8))
        for row in records:
            times = [int(row[k]) for k in EXPECTED_TICKET_KEYS]
            assert times[0] > 0 and times == sorted(times)
        print(name, len(records), len(records))
    print(name,p['sync_count'],p['durability_cycle_trace']['dropped_client_resumes'])
print(len(PLAN),'verified')
