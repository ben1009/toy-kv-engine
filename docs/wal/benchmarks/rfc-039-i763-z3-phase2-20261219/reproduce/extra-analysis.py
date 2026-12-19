import json,csv,statistics as st
from pathlib import Path
def read(p):return json.loads((Path('extra')/p).read_text())
def write(path,rows):
 with open('extra-'+path+'.csv','w') as f:
  w=csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for row in rows for k in row)),lineterminator='\n')
  w.writeheader();w.writerows(rows)
fio=[];wal=[];diag=[]
for k,r in read('plan.json').items():
 x=read(k+'/result.json')
 m=read(k+'/run-metadata.json')
 t=m['elapsed_s']
 req,sectors,queue=[sum(z) for z in zip(*m['disk_delta'].values())]
 d=dict(run=k,**r,elapsed_s=t,process_nvme_mibs=sectors/2048/t,avg_qd=queue/1000/t,writes=req,avg_req_kib=sectors/2/req)
 if r['stage']=='fio':
  j=x['jobs'][0];w=j['write']
  d.update(mibs=w['bw_bytes']/1048576,iops=w['iops'],p99_us=w['clat_ns']['percentile']['99.000000']/1000,syncs=j['sync']['lat_ns']['N'] if 'N' in j['sync']['lat_ns'] else 0)
  fio.append(d);continue
 o=x['result'];lat=x['latency'];n=o['ops']
 d.update(tps=o['ops_per_sec'],process_tps=n/t,bench_s=o['measure_elapsed_ms']/1000,cpu_us=(o['process_cpu_system_ms']+o['process_cpu_user_ms'])*1e3/n,p99_ms=lat['p99_ms'],p999_ms=lat['p999_ms'],b_per_put=sectors*512/n)
 if r['build']!='release':
  p=o['wal_pipeline'];e=p['wal_io_end'];a=p['wal_io_start'];ex=e['sliding_extent_preparation'];tr=p.get('durability_cycle_trace') or {}
  d.update(syncs=p['sync_count'],kv_sync=n/p['sync_count'],sync_us=p['fdatasync_ns']/1e3/p['sync_count'],frontier_us=p['frontier_write_ns']/1e3/p['sync_count'],data_bytes=p['commit_bytes'],frontier_bytes=p['frontier_bytes'],extent_mode=ex['mode'],init_bytes=ex['initialized_bytes'],extent_wait_ns=ex['wait_ns'],fallocate_ns=ex['fallocate_elapsed_ns'])
  for key in ['worker_data_sqes_submitted','worker_data_writev_sqe_count','worker_data_writev_buffers_coalesced','worker_data_buffers_completed','worker_fsync_sqe_count']:
   d[key]=e[key]-a[key]
  for key in ['max_submitted_inflight_fsyncs','max_unretired_cycles','dual_fsync_inflight_ns','dual_fsync_cycle_count','dual_fsync_cycle_ratio']:d[key]=tr.get(key)
 (diag if r['build']=='diagnostic' else wal).append(d)
write('fio',fio);write('wal',wal);write('diagnostic',diag)
def group(rows,keys):
 groups={}
 for x in rows:groups.setdefault(tuple(x[k] for k in keys),[]).append(x)
 return groups
def summarize(rows,keys,fields):
 out=[]
 for key,rs in group(rows,keys).items():
  assert len(rs)==3
  out.append(dict(zip(keys,key))|{f:st.mean(x[f] for x in rs) for f in fields})
 return out
write('fio-means',summarize(fio,['ssd','bs_kib','depth','fdatasync_every'],['mibs','iops','p99_us','avg_qd','syncs']))
out=[]
for (stage,c),rs in group(wal,['stage','name']).items():
 knob={'writev':'writev','fsync':'cycle_fsync','extent':'extent','ssd':'ssd'}[stage]
 base={'writev':'8','fsync':'1/1','extent':'full','ssd':'1'}[stage]
 arms=group(rs,[knob]);ref=sorted(arms[(base,)],key=lambda x:x['rep'])
 for (arm,),xs in arms.items():
  xs.sort(key=lambda x:x['rep'])
  assert len(xs)==len(ref)==8
  row=dict(stage=stage,C=c,arm=arm)
  for f in ['tps','process_tps','cpu_us','p99_ms','p999_ms','b_per_put','process_nvme_mibs','avg_qd','avg_req_kib']:
   row[f]=st.mean(x[f] for x in xs)
   row[f+'_pct']=100*(row[f]/st.mean(x[f] for x in ref)-1)
  row['wins']=sum(x['tps']>y['tps'] for x,y in zip(xs,ref))
  out.append(row)
write('wal-means',out)
