import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

ROOT = Path('results')
PLAN = ['cycle1','sample1','sample2','cycle2','cycle3','sample3']

def dump(path, obj):
    path.write_text(json.dumps(obj,indent=2)+'\n')

def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def stats(device):
    values = Path('/sys/block',device,'stat').read_text().split()
    return [int(values[i]) for i in (4,6,10)]

def main():
    config = json.loads(Path('config.json').read_text())
    sha = Path('sha').read_text().strip()
    assert config['sha']==sha
    disk = (ROOT/'disks').read_text().strip()
    assert Path('/mnt/p2single').is_mount()
    dump(ROOT/'plan.json',PLAN)
    completed = started = 0
    try:
        for name in PLAN:
            out = ROOT/name
            out.mkdir()
            cmd = config['command'][:]
            sample = name.startswith('sample')
            cmd[3] = './sample' if sample else './probe'
            cmd[cmd.index('--num')+1]='49152'
            cmd.remove('--no-cleanup')
            cmd += ['--wal-durability-cycle-client-sample-every','1']
            flags=dict(config['env'],TOYKV_BENCH_V8_WORKER_CRITICAL_PATH='1')
            assert not Path('sample.csv').exists()
            with tempfile.TemporaryDirectory(dir='/mnt/p2single') as work:
                cmd[cmd.index('--path')+1]=str(Path(work)/'db')
                started+=1
                before=stats(disk)
                begin=time.monotonic()
                res=subprocess.run(cmd,env={**{k:v for k,v in os.environ.items() if not k.startswith('TOYKV')},**flags},capture_output=True,timeout=90)
                elapsed=time.monotonic()-begin
                delta=[v-u for v,u in zip(stats(disk),before)]
                (out/'stderr').write_bytes(res.stderr)
                res.check_returncode()
                x=json.loads(res.stdout)
                assert x['result']['ops']==49152
                (out/'result.json').write_bytes(res.stdout)
                if sample:
                    Path('sample.csv').rename(out/'tickets.csv')
                dump(out/'run-metadata.json',dict(run_id=name,sha=sha,command=cmd,env=flags,exit=res.returncode,
                     binary=digest(Path(cmd[3])),patch=digest(ROOT/'probe.patch') if sample else None,
                     elapsed_s=elapsed,disk_delta=delta))
                completed+=1
                print(name,elapsed,delta,flush=True)
    finally:
        ok=completed==len(PLAN)
        dump(ROOT/'summary.json',dict(complete=ok,planned_runs=len(PLAN),completed_runs=completed))
        dump(ROOT/'remote-exit.json',dict(failed=not ok,runs_started=started))
    subprocess.run(['tar','czf','capture.tgz','results'],check=True)
    Path('capture.sha256').write_text(digest(Path('capture.tgz'))+'  capture.tgz\n')

if __name__=='__main__':
    main()
