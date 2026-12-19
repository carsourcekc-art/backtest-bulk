#!/usr/bin/env python3
"""Resume and publish exact structured catalysts once all original field projections exist."""
import argparse,calendar,datetime as dt,json,os,subprocess,sys,time
from pathlib import Path
from rebuild import sha,promote
def invoke(code,*args):subprocess.run([sys.executable,str(Path(__file__).parent/code),*map(str,args)],check=True)
def first(m):return dt.date.fromisoformat(m.replace("_","-")+"-01")
def last(m):
    p=first(m)
    return p.replace(day=calendar.monthrange(p.year,p.month)[1])
def main():
    q=argparse.ArgumentParser(description=__doc__)
    q.add_argument("--root",type=Path,required=True);q.add_argument("--cache",type=Path,required=True)
    q.add_argument("--sec-index",type=Path,required=True);q.add_argument("--workers",type=int,default=1)
    q.add_argument("--wait-seconds",type=int,default=5400)
    a=q.parse_args()
    cache,frozen=a.cache,a.root/"frozen"
    full=a.root/"full_event_fields";extra=a.root/"extra_audit_final"
    staged=a.root/"stage_c_lookbacks";markers=a.root/"stage_c_ready";markers.mkdir(exist_ok=True)
    indices=json.loads((cache/"index.json").read_text())["partitions"]
    expected=[r["partition"] for r in indices];months=sorted({p[-7:] for p in expected})
    start=time.monotonic()
    while True:
        missing=[p for p in expected if not (full/(p+".parquet")).is_file() or not (full/(p+".json")).is_file()]
        if not missing:break
        if time.monotonic()-start>a.wait_seconds:raise TimeoutError("Missing "+str(missing))
        print(f"Original projections {len(expected)-len(missing)}/{len(expected)} complete",flush=True)
        time.sleep(12)
    for i in indices:
        p=full/(i["partition"]+".parquet")
        r=json.loads(p.with_suffix(".json").read_text())
        pinned=r.get("original_sha256") or r.get("source_sha") or r.get("source_sha256") or r.get("source_hash")
        if pinned and pinned!=i["sha256"]:raise ValueError("wrong source revision "+p.name)
        digest=r.get("sha256") or r.get("projection_sha256") or r.get("output_sha256")
        if digest and digest!=sha(p):raise ValueError("axis projection digest mismatch "+p.name)
    report=extra/"Eligibility_And_Incremental_Audit.json"
    for attempt in range(3):
        try:
            if not report.is_file() or json.loads(report.read_text())["projected_partitions"]!=len(expected):
                invoke("audit_structured_delta.py","--projections",full,"--sec-index",a.sec_index,"--frozen",frozen,"--out",extra)
            invoke("apply_structured_delta.py","--eligible",extra/"eligible.parquet","--cache",cache,"--frozen",frozen)
            break
        except Exception:
            if attempt==2:raise
            time.sleep((attempt+1)*8)
    changed=[]
    for m in months:
        r=json.loads((frozen/"monthly"/(m+".json")).read_text())
        dates=r.get("stage_c_major_dates",[])
        changed.extend(dt.date.fromisoformat(s) for s in dates)
    impact=[m for m in months if any(d<=last(m) and d+dt.timedelta(days=89)>=first(m) for d in changed)]
    if impact:
        cmd=["--cache",cache,"--events",frozen/"monthly","--out",staged,"--workers",a.workers]
        for m in impact:cmd+=["--month",m]
        invoke("lookbacks.py",*cmd)
        for m in impact:
            new=staged/(m+".parquet"); rec=new.with_suffix(".json"); r=json.loads(rec.read_text())
            if r.get("sha256")!=sha(new):raise ValueError("lookback stage mismatch "+m)
            dst=frozen/"lookback"/new.name;prev=sha(dst)
            if prev!=r["sha256"]:new.replace(dst)
            else:new.unlink()
            r.update(stage_c_verified=True,prior_sha256=prev)
            promote(dst.with_suffix(".json"),r)
    receipt=frozen/"lookback"/"lookback_reconciliation.json"
    r=json.loads(receipt.read_text())
    counts=[json.loads((frozen/"lookback"/(m+".json")).read_text()) for m in months]
    r.update(counts={k:sum(x[k] for x in counts) for k in r["counts"]},stage_c_months=impact)
    promote(receipt,r)
    invoke("audit.py",frozen)
    for m in months:
        event=frozen/"monthly"/(m+".parquet"); e=json.loads(event.with_suffix(".json").read_text())
        look=frozen/"lookback"/(m+".parquet"); l=json.loads(look.with_suffix(".json").read_text())
        if sha(event)!=e["sha256"] or sha(look)!=l["sha256"]:raise ValueError("final gate mismatch "+m)
        promote(markers/(m+".json"),dict(month=m,verified=True,
          catalyst_sha256=e["sha256"],lookback_sha256=l["sha256"],events_changed=(e.get("stage_c_new",0)>0),lookback_recalculated=m in impact))
    print("Stage C release gate ready across "+str(len(months))+" months",flush=True)
if __name__=="__main__":main()

