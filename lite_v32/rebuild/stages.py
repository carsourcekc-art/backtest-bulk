"""Private-only ordered batch supervisor.

A local operator supplies fixed argv and stage prerequisites in a private JSON.
Do not use a plan obtained from a dataset or a remotely dispatched payload.
"""
import argparse,concurrent.futures as cf,fcntl,json,subprocess,time
from pathlib import Path
from assemble import atomic_json,sha

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--plan',type=Path,required=True)
    p.add_argument('--state',type=Path,required=True)
    p.add_argument('--workers',type=int,default=5)
    a=p.parse_args()
    a.state.mkdir(parents=True,exist_ok=True)
    with (a.state/'supervisor.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        plan=json.loads(a.plan.read_text())
        fingerprint=sha(a.plan)
        jobs={j['name']:j for j in plan}
        if len(jobs)!=len(plan):raise ValueError('Duplicate stage names')
        for n,j in jobs.items():
            if not n.replace('_','').isalnum() or any(d not in jobs for d in j.get('depends',[])):
                raise ValueError('Invalid stage or dependency')
            if not isinstance(j['argv'],list) or any(not isinstance(s,str) for s in j['argv']):
                raise ValueError('Use fixed argv, not shell text')
        def done(n):
            f=a.state/(n+'.receipt.json')
            return f.exists() and json.loads(f.read_text())['plan']==fingerprint and all(Path(k).is_file() for k in jobs[n].get('requires_after',[]))
        def run(n):
            j=jobs[n]
            with (a.state/(n+'.log')).open('a') as log:
                result=subprocess.run(j['argv'],cwd=j.get('cwd'),stdout=log,stderr=log,timeout=j.get('timeout_seconds',28800))
                if result.returncode != 0:return False
            if not all(Path(k).is_file() for k in j.get('requires_after',[])):return False
            atomic_json(a.state/(n+'.receipt.json'),{'stage':n,'plan':fingerprint})
            return True
        running={};failed={};retry={}
        workers=max(1,min(a.workers,12))
        with cf.ThreadPoolExecutor(max_workers=workers) as pool:
            while True:
                for n,f in list(running.items()):
                    if not f.done():continue
                    del running[n]
                    try:good=f.result()
                    except (OSError,subprocess.TimeoutExpired):good=False
                    if not good:
                        failed[n]=failed.get(n,0)+1
                        retry[n]=time.monotonic()+min(60,3**failed[n])
                complete={n for n in jobs if done(n)}
                atomic_json(a.state/'stage_checkpoint.json',{'complete':sorted(complete),'running':sorted(running),'attempts':failed})
                if len(complete)==len(jobs):return
                candidates=[n for n,j in jobs.items() if n not in complete|set(running) and failed.get(n,0)<j.get('tries',3) and all(d in complete for d in j.get('depends',[]))]
                if not running and not candidates:raise RuntimeError('Unresolved stages. See the private checkpoint and logs.')
                for n in candidates:
                    if len(running)>=workers:break
                    if retry.get(n,0)<=time.monotonic():running[n]=pool.submit(run,n)
                time.sleep(1)
if __name__=='__main__':main()
