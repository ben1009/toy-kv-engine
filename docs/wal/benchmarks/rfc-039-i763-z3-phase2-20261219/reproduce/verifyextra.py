from pathlib import Path
import json, extra
r=Path('extra')
def read(name):return json.loads((r/name).read_text())
s=read('summary.json')
e=read('remote-exit.json')
plan=read('plan.json')
assert s['complete'] is True and e['failed'] is False
assert plan==extra.schedule() and len(plan)==e['runs_started']==s['completed_runs']==s['planned_runs']==162
sha=Path('sha').read_text().strip()
assert sha==(r/'sha').read_text().strip()
for k,row in plan.items():
 m=read(k+'/run-metadata.json')
 x=read(k+'/result.json')
 assert m['run_id']==k and m['exit']==0 and m['config']==row and m['sha']==sha
 assert len(m['disk_delta'])==int(row['ssd']) and all(v[1]>0 for v in m['disk_delta'].values())
 if row['stage']=='fio':
  assert x['jobs'][0]['error']==0 and x['jobs'][0]['write']['bw_bytes']>0
  if int(row['fdatasync_every']):assert x['jobs'][0]['sync']['lat_ns']['N']>0
 else:
  assert x['result']['ops']==int(row['ops']) and x['result']['ops_per_sec']>0
  assert x['params']['wal_runtime_counters_available']==(row['build']!='release')
  assert x['params']['v8_max_inflight_tickets']==int(row['W'])
  if row['build']!='release':
   io=x['result']['wal_pipeline']['wal_io_end']
   assert io['worker_data_writev_max_iovecs']==int(row['writev'])
   assert ('fallocate' in io['sliding_extent_preparation']['mode'].lower())==(row['extent']=='fallocate-only')
print(len(plan),'verified')
