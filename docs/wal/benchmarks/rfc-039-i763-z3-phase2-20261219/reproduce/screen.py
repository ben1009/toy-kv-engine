import csv, json, time, hashlib, shutil, subprocess as sp, os, sys
from pathlib import Path
R=Path("results")
def dump(p,o): p.write_text(json.dumps(o,indent=2)+'\n')
def csvread(k):return list(csv.DictReader(open(k+"-plan.csv")))
def schedule():
 rows=[dict(x,stage='fio',build='fio') for x in csvread("fio")]
 for stage in ('writev','fsync','extent','ssd'):
  trials=[r for r in csvread('wal') if r['stage']==stage]
  rows.extend(trials)
  for r in trials:
   if r['rep']=='1':rows.append(dict(r,build='diagnostic'))
 return {f"{i:03}-{r['stage']}-{r['build']}":r for i,r in enumerate(rows,1)}
def stat(devices):
 ret={}
 for l in Path('/proc/diskstats').read_text().splitlines():
  a=l.split()
  if a[2] in devices:ret[a[2]]=[int(a[k]) for k in (7,9,13)]
 assert len(ret)==len(devices)
 return ret
def command(row,db):
 if row['stage']=='fio':
  return ['fio','--name=screen','--filename=/mnt/p2single/fio.dat','--rw=write','--size=4G','--direct=1','--ioengine=io_uring','--numjobs=1','--group_reporting=1','--time_based','--runtime=12','--ramp_time=3','--bs='+row['bs_kib']+'k','--iodepth='+row['depth'],'--fdatasync='+row['fdatasync_every'],'--output-format=json'],{}
 flags={'TOYKV_WAL_V8_'+k:v for k,v in dict(DURABILITY_MODE='native_async',BATCH_ADMISSION_MAX='1',NATIVE_BATCH_SEQUENCER='0',EXTENT_WINDOW_KIB='1024',MAX_INFLIGHT_TICKETS=row['W'],NATIVE_PREP_PERMITS='16',DATA_WRITEV_MAX_IOVECS=row['writev']).items()}
 flags['TOYKV_WAL_V8_EXTENT_'+('LOOKAHEAD' if row['extent']=='full' else 'FALLOCATE_ONLY')]='1'
 if row['stage']=='fsync':
  flags['TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW'],flags['TOYKV_BENCH_V8_WORKER_MAX_INFLIGHT_FSYNCS']=row['cycle_fsync'].split('/')
 binary='./release' if row['build']=='release' else './bench'
 cmd=['taskset','-c','0-15',binary,'--path',str(db),'--bench','wal_async_point','--threads',row['C'],'--tokio-threads','8','--pitr-format','v8','--wal','--pitr','--wal-io-mode','parallel','--compaction','none','--target-sst-size','536870912','--memtable-limit','4','--value-size','1024','--num',row['ops'],'--latency-sample-every','10','--output','json','--no-cleanup']
 if row['build']=='diagnostic' and row['stage']=='fsync':cmd.append('--wal-durability-cycle-trace')
 return cmd,flags
def run(k,row):
 d=R/k
 if (d/'run-metadata.json').exists():return
 d.mkdir(exist_ok=True)
 root=Path('/mnt/p2single' if row['ssd']=='1' else '/mnt/p2dual')
 assert root.is_mount()
 work=root/k
 work.mkdir()
 devs=(R/'disks').read_text().split()[:int(row['ssd'])]
 cmd,flags=command(row,work/'db')
 before=stat(devs)
 start=time.monotonic()
 res=sp.run(cmd,env={**os.environ,**flags},capture_output=True,timeout=90)
 elapsed=time.monotonic()-start
 after=stat(devs)
 (d/'stderr').write_bytes(res.stderr)
 if res.returncode:raise RuntimeError((k,res.returncode,res.stderr[-1500:]))
 obj=json.loads(res.stdout)
 if isinstance(obj,list):obj=obj[0]
 dump(d/'result.json',obj)
 if row['stage']=='fio':
  j,=obj['jobs']
  assert j['error']==0 and j['write']['io_bytes']>0
  rate=j['write']['bw_bytes']/1048576
 else:
  p=obj['params']
  assert p['v8_max_inflight_tickets']==int(row['W']) and p['v8_native_prep_permits']==16 and p['v8_native_direct_tokio_point']
  assert p['wal_runtime_counters_available']==(row['build']!='release')
  assert obj['result']['ops']==int(row['ops'])
  rate=obj['result']['ops_per_sec']
 delta={x:[i-j for i,j in zip(after[x],before[x])] for x in devs}
 assert all(v[1]>0 for v in delta.values())
 dump(d/'run-metadata.json',dict(run_id=k,config=row,command=cmd,env=flags,elapsed_s=elapsed,disk_delta=delta,exit=0,sha=Path('sha').read_text().strip()))
 print(k,row.get('C',''),round(rate,1),flush=True)
 shutil.rmtree(work)
def main():
 plan=schedule()
 dump(R/'plan.json',plan)
 count=0
 try:
  for k,r in plan.items():
   if k=='001-fio-fio' and not (R/k/'run-metadata.json').exists():
    sp.run(['fio','--name=prepare','--filename=/mnt/p2single/fio.dat','--size=4G','--bs=1M','--rw=write','--direct=1','--end_fsync=1','--output=results/fio-prepare.txt'],check=True)
   run(k,r)
   count+=1
 finally:
  ok=count==len(plan)
  dump(R/'summary.json',dict(complete=ok,completed_runs=count,planned_runs=len(plan)))
  dump(R/'remote-exit.json',dict(failed=not ok,runs_started=min(count+1,len(plan))))
 sp.run(['tar','czf','phase2.tgz','results'],check=True)
 with open('phase2.sha256','w') as f:sp.run(['sha256sum','phase2.tgz'],stdout=f,check=True)
 print('COMPLETE')
if __name__=='__main__':main()
