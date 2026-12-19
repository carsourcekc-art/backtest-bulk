"""Expose monthly readiness as soon as reconciled lookback shards finish."""
import argparse,calendar,datetime as dt,json,os,time
from pathlib import Path
from rebuild import duckdb,sha,promote
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("root",type=Path);p.add_argument("--timeout",type=int,default=1800);a=p.parse_args()
    root=a.root; frozen=root/"frozen"; staging=root/"stage_c_lookbacks";ready=root/"stage_c_ready"
    ready.mkdir(exist_ok=True); deadline=time.monotonic()+a.timeout
    phase=frozen/"Stage_C_Reconciliation.json"
    while not phase.exists() or json.loads(phase.read_text()).get("status")!="COMPLETE":
        if time.monotonic()>deadline:raise TimeoutError("waiting for Stage C event receipts")
        time.sleep(3)
    allr={p.stem:json.loads(p.read_text()) for p in sorted((frozen/"monthly").glob("????_??.json"))}
    dates=[dt.date.fromisoformat(d) for r in allr.values() for d in r.get("stage_c_major_dates",[])]
    d=duckdb.connect(config={"threads":"1","memory_limit":"150MB"})
    for m,r in allr.items():
        start=dt.date.fromisoformat(m.replace("_","-")+"-01");end=start.replace(day=calendar.monthrange(start.year,start.month)[1])
        affected=any(dd<=end and dd+dt.timedelta(days=89)>=start for dd in dates)
        look=frozen/"lookback"/(m+".parquet");lr=look.with_suffix(".json");e=frozen/"monthly"/(m+".parquet")
        if not ready.joinpath(m+".json").exists() and affected:
            shard=staging/(m+".parquet");sr=shard.with_suffix(".json")
            while not sr.is_file():
                if time.monotonic()>deadline:raise TimeoutError("waiting for Stage C lookback "+m)
                time.sleep(2)
            w=json.loads(sr.read_text())
            if sha(look)!=w["sha256"]:
                temp=look.with_suffix(".stream.tmp")
                try:os.link(shard,temp)
                except FileNotFoundError:
                    if sha(look)!=w["sha256"]:raise
                if temp.exists():
                    if sha(temp)!=w["sha256"] or d.read_parquet(str(temp)).count("*").fetchall()[0][0]!=w["rows"]:
                        raise ValueError(m+" staged lookback mismatch")
                    prev=sha(look)
                    temp.replace(look)
                    w.update(stage_c_verified=True,prior_sha256=prev)
                    promote(lr,w)
            else:
                prev=json.loads(lr.read_text())
                if prev.get("sha256")!=w["sha256"] or not prev.get("stage_c_verified"):
                    w.update(stage_c_verified=True,prior_sha256=prev.get("sha256"));promote(lr,w)
        l=json.loads(lr.read_text())
        if sha(e)!=r["sha256"] or sha(look)!=l["sha256"]:raise ValueError(m+" ready pair checksum failed")
        promote(ready/(m+".json"),dict(month=m,verified=True,catalyst_sha256=r["sha256"],lookback_sha256=l["sha256"],
                 events_changed=r.get("stage_c_new",0)>0,lookback_recalculated=affected))
        print(m,"READY",flush=True)
if __name__=="__main__":main()

