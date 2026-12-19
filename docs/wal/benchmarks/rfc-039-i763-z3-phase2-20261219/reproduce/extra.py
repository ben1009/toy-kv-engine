import screen as s
from pathlib import Path
import shutil,subprocess as sp
R=Path('extra')
def schedule():
 rows=[]
 for rep in range(1,4):
  for bs,depth,period in [(48,2,6),(48,8,0),(1024,32,0)]:
   for d in ([1,2] if rep%2 else [2,1]):
    rows.append(dict(stage='fio',build='fio',ssd=str(d),rep=str(rep),depth=str(depth),bs_kib=str(bs),fdatasync_every=str(period)))
 for rep in range(1,9):
  for i,(name,c,w,n) in enumerate([('C128',128,128,128000),('C256',256,256,128000),('C512',512,512,128000),('C256W128',256,128,128000),('C512W256',512,256,128000),('C1',1,128,20000),('C32',32,128,128000),('Mixed',16,128,128000),('Batch64',16,128,640000)]):
   for cap in ([8,16] if (i+rep)%2 else [16,8]):
    rows.append(dict(stage='writev',name=name,rep=str(rep),C=str(c),W=str(w),P='16',build='release',ssd='1',writev=str(cap),cycle_fsync='1/1',extent='full',ops=str(n)))
 return {f"extra-{i:03}-{r['stage']}":r for i,r in enumerate(rows,1)}
orig=s.command
def command(row,db):
 cmd,env=orig(row,db)
 if row['stage']=='fio':
  cmd=[z.replace('p2single','p2dual') if row['ssd']=='2' else z for z in cmd]
 else:
  name=row['name']
  if name in ('Batch64','C1'):cmd[cmd.index('--latency-sample-every')+1]='1'
  if name=='Batch64':
   cmd[cmd.index('wal_async_point')]='wal_batch_concurrent'
   cmd.extend(['--wal-batch-size','64'])
  if name=='Mixed':
   cmd[cmd.index('wal_async_point')]='wal_mixed_point_batch'
   cmd.extend(['--wal-batch-size','16','--mixed-batch-threads','2'])
 return cmd,env
if __name__=='__main__':
 R.mkdir(exist_ok=True)
 for name in ('sha','disks','binaries.sha256'):shutil.copy2(Path('results')/name,R/name)
 shutil.copy2('extra.py',R/'extra.py')
 sp.run(['sha256sum','-c','results/binaries.sha256'],check=True)
 s.R=R
 s.command=command
 plan=schedule()
 s.dump(R/'plan.json',plan)
 assert Path('/mnt/p2dual').is_mount()
 if not (R/'extra-001-fio').exists():
  sp.run(['fio','--name=prepare','--filename=/mnt/p2dual/fio.dat','--size=4G','--bs=1M','--rw=write','--direct=1','--end_fsync=1','--output=extra/fio-prepare.txt'],check=True)
 count=0
 try:
  for k,r in plan.items():
   s.run(k,r);count+=1
 finally:
  ok=count==len(plan)
  s.dump(R/'summary.json',dict(complete=ok,completed_runs=count,planned_runs=len(plan)))
  s.dump(R/'remote-exit.json',dict(failed=not ok,runs_started=min(count+1,len(plan))))
 sp.run(['tar','czf','extra.tgz','extra'],check=True)
 with open('extra.sha256','w') as f:sp.run(['sha256sum','extra.tgz'],stdout=f,check=True)
 print('COMPLETE')
