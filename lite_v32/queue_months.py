"""Start the next ready month as soon as a bounded worker is available."""
import argparse,concurrent.futures as cf,datetime as dt,json,subprocess,sys,time
from pathlib import Path
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--root',type=Path,required=True);p.add_argument('--workers',type=int,default=4)
p.add_argument('--out',type=Path);p.add_argument('--caps',type=Path);p.add_argument('--events',type=Path);p.add_argument('--structured',type=Path);p.add_argument('--ready-gate',type=Path);p.add_argument('--spool-limit',type=int,default=400_000_000)
a=p.parse_args()
root=a.root;parts=root/'parts';events=a.events or root/'events_month';out=a.out or root/'out'
out.mkdir(exist_ok=True)
i=json.loads((root/'index.json').read_text())
months=sorted({x['partition'][-7:] for x in i['partitions']});running={};failed={}
def prerequisites(m):
 prev=(dt.date.fromisoformat(m.replace('_','-')+'-01')-dt.timedelta(days=1)).strftime('%Y_%m')
 ps=[x['partition'] for x in i['partitions'] if x['partition'][-7:] in (m,prev)]
 f=events/(m+'.parquet')
 if (not a.caps or (a.caps/(m+'.parquet')).is_file()) and f.exists() and (not a.structured or ((a.structured/(m+'.parquet')).exists() and (a.structured/(m+'.json')).exists())) and all((parts/(k+'.json')).is_file() for k in ps):
  return f
def build(m,ev):
 script=Path(__file__).with_name('build_month.py')
 args=[sys.executable,str(script),'--month',m.replace('_','-'),'--index',str(root/'index.json'),'--parts',str(parts),'--out',str(out),'--events',str(ev)]
 if a.caps:args+=['--caps',str(a.caps/(m+'.parquet'))]
 if a.structured:args+=['--structured',str(a.structured/(m+'.parquet'))]
 f=out/(m+'.log')
 with f.open('a') as log:return subprocess.run(args,stdout=log,stderr=log,timeout=420).returncode
with cf.ThreadPoolExecutor(max(1,min(a.workers,8))) as pool:
 while True:
  for m,s in list(running.items()):
   if not s.done():continue
   del running[m]
   try:code=s.result()
   except Exception:code=1
   if code:failed[m]=failed.get(m,0)+1
   (out/'queue_checkpoint.json').write_text(json.dumps({'failed_attempts':failed,'done':[k for k in months if (out/(k+'.receipt.json')).exists()]})+'\n')
  todo=[m for m in months if not (out/(m+'.receipt.json')).exists() and failed.get(m,0)<3]
  if not todo and not running:break
  room=sum(f.stat().st_size for f in out.glob('*.csv'))<a.spool_limit
  gate=not a.ready_gate or a.ready_gate.is_file()
  if room and gate:
   for m in todo:
    if len(running)>=a.workers:break
    if m not in running and (ev:=prerequisites(m)):running[m]=pool.submit(build,m,ev)
  time.sleep(2)
n=sum((out/(m+'.receipt.json')).is_file() for m in months)
print(n,'of',len(months),failed,flush=True)
if n!=len(months):raise SystemExit(1)
