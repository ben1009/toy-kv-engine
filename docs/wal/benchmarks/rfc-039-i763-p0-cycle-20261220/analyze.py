"""Run from p0-cycle. Inputs are archived diagnostics and six Z3 probes."""
import csv
import gzip
import json
import statistics as st
from pathlib import Path

base = Path('../rfc-039-i763-z3-phase2-20261219')
inputs = Path('inputs')
if not __debug__:
    raise RuntimeError('Run without -O so validation is enabled')

def save(name, rows):
    with open(name + '.csv', 'w') as f:
        w = csv.DictWriter(f, fieldnames=rows[0], lineterminator='\n')
        w.writeheader()
        w.writerows(rows)

def pipeline(path):
    result = json.loads(path.read_text())['result']
    p = result['wal_pipeline']
    t = p['durability_cycle_trace']
    assert not any(t[k] for k in ('dropped_cycles', 'invalid_cycle_order_count',
        'missing_head_ticket_inputs_ready_cycle_count', 'missing_t1_observed_ready_cycle_count',
        't1_to_t2_attribution_overflow_count'))
    assert t['cycle_count'] == p['sync_count'] == p['frontier_writes']
    assert result['ops'] == p['commit_buffers'] == p['wal_io_end']['worker_data_buffers_completed']
    return result,p,t

rows=[]
for rec in csv.DictReader(open(base/'diagnostic.csv')):
    if rec['stage'] != 'fsync':
        continue
    result,p,t = pipeline(inputs/(rec['run']+'.json'))
    assert result['ops'] == int(rec['ops']) == 128000
    assert p['sync_count'] == int(rec['syncs'])
    n=t['cycle_count']
    ops=result['ops']
    r=dict(run=rec['run'],C=rec['C'],window=rec['cycle_fsync'],cycles=n,
           overlap_cycles=t['overlapped_cycle_count'],puts_per_cycle=ops/n,
           window_us_per_cycle=result['measure_elapsed_ms']*1000/n,
           credit_us=p['native_async_credit_wait_ns']/ops/1000,
           prep_us=p['native_preparation_wait_ns']/ops/1000,
           credit_grants=p['v8_credit_grants'],backlog_samples=t['fsync_cqe_backlog_samples'],
           ready=t['ready_tickets_at_fsync_cqe_mean'],inflight_sqes=t['inflight_data_at_fsync_cqe_mean'],
           empty_pct=t['empty_queue_on_fsync_cqe_pct'],resumes=t['client_resume_count'],
           dropped_resumes=t['dropped_client_resumes'],wide_sync=p['fdatasync_ns']/n/1000,
           wide_frontier=p['frontier_write_ns']/n/1000)
    assert p['native_async_credit_wait_count']==p['native_preparation_wait_count']==ops
    for k in ('prev_t7_to_t3','head_ticket_inputs_ready_to_observed_ready',
              'wait_prev_cycle_from_head_ticket_inputs_ready','wait_prev_cycle_observed',
              't1_observed_to_t2','t2_to_t3','t3_to_t4','t4_to_t5','t5_to_t6','t6_to_t7',
              'extent_prepare','wait_coalesce','wait_coordinator_retry'):
        assert t[k]['count']==n-(k=='prev_t7_to_t3')
        r[k]=t[k]['mean_ns']/1000
    r.update(ready_after_prev=None,seal_after_prev=None,pre_submit_sync=None,
             frontier_extra=None,serial_sum=None,edge_residual=None)
    if rec['cycle_fsync']=='1/1':
        assert not r['overlap_cycles'] and r['backlog_samples']==n
        r['ready_after_prev']=(r['head_ticket_inputs_ready_to_observed_ready']-
            r['wait_prev_cycle_from_head_ticket_inputs_ready']+r['wait_prev_cycle_observed'])
        r['seal_after_prev']=r['t1_observed_to_t2']-r['wait_prev_cycle_observed']
        r['pre_submit_sync']=r['wide_sync']-r['t5_to_t6']
        r['frontier_extra']=r['wide_frontier']-r['t3_to_t4']
        r['serial_sum']=r['prev_t7_to_t3']*(n-1)/n+sum(r[f't{i}_to_t{i+1}'] for i in range(3,7))
        r['edge_residual']=r['window_us_per_cycle']-r['serial_sum']
        assert 0<=r['edge_residual']<2
    rows.append(r)
assert len(rows)==9
save('z3',rows)
checks=[]
for kind in ('cycle','sample'):
    for i in range(1,4):
        name=kind+str(i)
        x,p,t=pipeline(inputs/(name+'.json'))
        assert x['ops'] == t['total_observed_client_waits'] == t['client_resume_count'] == 49152
        assert t['valid_trace_matched_client_resumes']==49152 and not t['dropped_client_resumes']
        w=p['worker_critical_path']
        assert not w['publish_attribution_overflow_count']
        r=dict(run=name,ms=x['measure_elapsed_ms'],cycles=t['cycle_count'],
               extent_us=t['extent_prepare']['mean_ns']/1000,
               publish_resume_us=t['t7_to_t8']['mean_ns']/1000)
        r['data_cqe_during_fsync_per_cycle']=w['data_cqe_during_fsync_count']/t['cycle_count']
        for k in ('prev_t7_to_t3','t2_to_t3','t3_to_t4','t4_to_t5','t5_to_t6','t6_to_t7'):
            r[k+'_us']=t[k]['mean_ns']/1000
        for k in ('publish_total','publish_coordinator_wake','publish_coordinator_lock_wait',
                  'publish_to_durable','publish_retire_resources','publish_coordinator_state_update',
                  'publish_mark_durable','publish_retire_guards','publish_post_guards',
                  'publish_unattributed','frontier_enqueue_to_submit','fsync_enqueue_to_submit',
                  'fsync_submit_syscall','fsync_submit_return_to_cqe','worker_ppoll_wait'):
            r[k+'_us_per_cycle']=w[k]['total_ns']/1000/t['cycle_count']
        checks.append(r)
save('probe-checks',checks)
stages=[]
for i in range(1,4):
    with gzip.open(inputs/f'sample{i}.csv.gz', 'rt') as source:
        samples=list(csv.DictReader(source))
    assert [int(r['ticket']) for r in samples]==list(range(3,49152,8))
    keys=list(samples[0])[1:]
    assert keys == ('credit admit enqueue accept submit returned cqe ready seal frontier '
                    'frontier_seen sync sync_seen publish wake poll resume').split()
    for row in samples:
        times=[int(row[k]) for k in keys]
        assert times[0]>0 and times==sorted(times)
    for a,b in list(zip(keys,keys[1:]))+[('admit','submit'),('submit','cqe'),('publish','resume')]:
        v=sorted((int(row[b])-int(row[a]))/1000 for row in samples)
        stages.append(dict(run=i,stage=a+'-'+b,n=len(v),mean_us=st.mean(v),
            median_us=st.median(v),p99_us=v[(99*len(v)+99)//100-1]))
save('ticket-stages',stages)
for r in rows:
    if r['window']=='1/1':
        print(r['C'],[(k,round(v,3)) for k,v in list(r.items())[-6:]],r['credit_grants'])
for s in dict.fromkeys(r['stage'] for r in stages):
    print(s,*(round(st.median(r[k] for r in stages if r['stage']==s),2) for k in ('mean_us','median_us','p99_us')))
