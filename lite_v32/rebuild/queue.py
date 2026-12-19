"""Run validated month jobs without model involvement; resume at a safe month boundary."""
import argparse,concurrent.futures as cf,fcntl,json,os,shutil,subprocess,sys,time
from pathlib import Path
from assemble import atomic_json,pin_index,sha

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('config','pins','baseline','out'):
        p.add_argument('--'+k,type=Path,required=True)
    for k in ('reference','caps'):
        p.add_argument('--'+k,type=Path)
    p.add_argument('--workers',type=int,default=5)
    p.add_argument('--timeout',type=int,default=1200)
    p.add_argument('--max-attempts',type=int,default=5)
    p.add_argument('--max-spool-mib',type=int,default=580)
    p.add_argument('--min-free-mib',type=int,default=325)
    p.add_argument('--delivery-ledger',type=Path)
    p.add_argument('--ready-timeout',type=int,default=28800)
    a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True); a.baseline.mkdir(parents=True,exist_ok=True)
    lock=(a.out/'.producer.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    manifest=json.loads(a.config.read_text())
    pins=pin_index(a.pins);months=sorted({f[:7] for f in pins})
    running={};failure={};retry={};worker_limit=max(1,min(12,a.workers))
    scripts=Path(__file__).resolve().parent
    def monthbuild(m):
        with (a.out/(m+'.log')).open('a') as log:
            if not all((a.baseline/k).is_file() and sha(a.baseline/k)==pins[k]['sha256'] for k in pins if k[:7]==m):
                assert a.reference and a.caps,'missing verified prior release baseline'
                r=a.reference
                subprocess.run([sys.executable,str(scripts.parent/'build_month.py'),'--month',m.replace('_','-'),'--index',str(r/'index.json'),'--parts',str(r/'parts'),'--out',str(a.baseline),'--caps',str(a.caps/(m+'.parquet')),'--events',str(r/'events_month'/(m+'.parquet')),'--structured',str(r/'structured_month'/(m+'.parquet'))],stdout=log,stderr=log,check=True,timeout=a.timeout)
            subprocess.run([sys.executable,str(scripts/'assemble.py'),'--month',m,'--baseline',str(a.baseline),'--pins',str(a.pins),'--config',str(a.config),'--out',str(a.out)],stdout=log,stderr=log,check=True,timeout=a.timeout)
            if a.reference:
                for f in a.baseline.glob(m+'_*.csv'):f.unlink()
    def done(m):
        f=a.out/(m+'.receipt.json')
        if not f.exists():return False
        try:
            r=json.loads(f.read_text())
            assert r['month']==m and len(r['files'])==6
            return all((a.out/x['file']).is_file() and (a.out/x['file']).stat().st_size==x['bytes'] or (a.delivery_ledger and (a.delivery_ledger/(x['file']+'.json')).is_file()) for x in r['files'])
        except (ValueError,KeyError,AssertionError):return False
    prev_progress=time.monotonic(); successes=0
    with cf.ThreadPoolExecutor(max_workers=worker_limit) as pool:
        while True:
            for m,f in list(running.items()):
                if not f.done():continue
                del running[m]
                try:f.result()
                except (Exception,):
                    failure[m]=failure.get(m,0)+1
                    retry[m]=time.monotonic()+min(60,2**failure[m])
                    worker_limit=max(1,worker_limit-1);successes=0
                else:
                    successes+=1
                    if successes>=3 and worker_limit<a.workers:
                        worker_limit+=1;successes=0
            completed=[m for m in months if done(m)]
            old_count=locals().get('old_count',0)
            if len(completed)>old_count:prev_progress=time.monotonic()
            old_count=len(completed)
            needed=[m for m in months if m not in completed and failure.get(m,0)<a.max_attempts]
            atomic_json(a.out/'queue_checkpoint.json',{'complete':completed,'workers':worker_limit,'running':sorted(running),'attempts':failure,'required_months':len(months)})
            if len(completed)==len(months):break
            if not running and (not needed or time.monotonic()-prev_progress>a.ready_timeout):
                raise RuntimeError('Release incomplete; inspect checkpoint and month logs. Restart same command to resume.')
            spool=sum(f.stat().st_size for f in a.out.iterdir() if f.suffix in ('.csv','.parquet'))
            free=shutil.disk_usage(a.out).free
            if spool < a.max_spool_mib*2**20 and free>a.min_free_mib*2**20:
                for m in needed:
                    if len(running)>=worker_limit:break
                    if m in running or retry.get(m,0)>time.monotonic():continue
                    if not all((Path(x['path'])/(m+'.parquet')).is_file() for x in manifest['overlays']):continue
                    if not done(m):
                        (a.out/(m+'.receipt.json')).unlink(missing_ok=True)
                        running[m]=pool.submit(monthbuild,m)
            time.sleep(2)
    print(f'Validated {len(months)} calendar months in both formats.')
if __name__=='__main__':main()
