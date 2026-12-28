import csv,json,statistics as s
E=json.load(open('events.json'))
for a in 'abc':
 R=[r for r in csv.DictReader(open('runs.csv')) if r['arm']==a]
 G=[g for r in R for g in E[r['run_id']]['gates']]
 print(a,[(k,round(s.mean(float(r[k]) for r in R),3)) for k in ('tps','p999_ms','max_ms','dev_bw_mib_s','dev_avg_qd')],max(float(r['max_ms']) for r in R))
 T=[r for r in csv.DictReader(open('tails.csv')) if '_'+a+'_' in r['run_id']]
 print(sum(int(r['n']) for r in T),s.mean(float(r['p9999_ms']) for r in T))
 if G:
  for p in ['closed open','closed drained','sync synced','prepare prepared','finish finished','prepared manifest1','manifest1 manifest1_done','sidecar sidecar_done','sidecar_done manifest2','manifest2 manifest2_done','successor installed','create created','switch switched']:
   i,j=p.split()
   print(p,round(s.mean(g[j]-g[i] for g in G)/1e6,3))
