"""Commit exact independently dated candidate overlays, one verified atomic monthly checkpoint per stage."""
import argparse,datetime as dt,json
from pathlib import Path
from rebuild import duckdb,sha,promote
def apply(a,d,month):
    src=a.frozen/"monthly"/(month+".parquet")
    receipt=src.with_suffix(".json")
    r=json.loads(receipt.read_text())
    if r.get("stage_c_verified") and r.get("stage_c_input_sha256")==a.input_sha and r.get("sha256")==sha(src): return r
    if r.get("sha256")!=sha(src):raise RuntimeError(month+" existing frozen output checksum mismatch")
    d.read_parquet(str(src)).create_view("orig",replace=True)
    d.execute(f"""CREATE OR REPLACE TEMP TABLE q AS SELECT * FROM eligible WHERE strftime(trade_date,'%Y_%m')='{month}'""")
    # Join exact surviving publication-grade event only. Existing labels and records remain intact.
    d.execute("""CREATE OR REPLACE TEMP TABLE extra AS
     WITH cand AS (
      SELECT q.*,coalesce(o.ordinary_count,0) prior_ordinary
      FROM q LEFT JOIN orig o USING(ticker,trade_date)
      WHERE NOT EXISTS (
       SELECT 1 FROM json_each(o.events::JSON) j
       WHERE regexp_replace(j.value->>'source_event_id','-','','g')=regexp_replace(q.source_event_id,'-','','g')
          OR (j.value->>'date')::DATE=q.public_on
            AND trim(regexp_replace(lower(j.value->>'headline'),'[^[:alnum:]]+',' ','g'))
                 =trim(regexp_replace(lower(q.title),'[^[:alnum:]]+',' ','g'))
      )
     )
     SELECT * EXCLUDE(prior_ordinary) FROM cand
      QUALIFY major OR row_number() OVER(PARTITION BY ticker,trade_date,major ORDER BY public_on DESC,event_id)<=20-prior_ordinary
    """)
    d.execute("""CREATE OR REPLACE TEMP VIEW additions AS SELECT ticker,trade_date,
      to_json(list(struct_pack(date:=public_on,category:=kind,headline:=title,publisher:=publisher,source:=source,event_id:=event_id,
        source_event_id:=source_event_id,published_at:=NULL::VARCHAR,major:=major,negative:=negative)
        ORDER BY major DESC,public_on DESC,event_id))::VARCHAR events,
      count(*) FILTER(WHERE major)::INTEGER major_count,count(*) FILTER(WHERE NOT major)::INTEGER ordinary_count
      FROM extra GROUP BY 1,2
    """)
    d.execute("""CREATE OR REPLACE TEMP VIEW final AS SELECT coalesce(x.ticker,y.ticker) ticker,coalesce(x.trade_date,y.trade_date) trade_date,
        CASE WHEN y.events IS NULL THEN x.events WHEN x.events IS NULL THEN y.events ELSE left(x.events,-1)||','||substr(y.events,2) END events,
        (coalesce(x.major_count,0)+coalesce(y.major_count,0))::INTEGER major_count,
        (coalesce(x.ordinary_count,0)+coalesce(y.ordinary_count,0))::INTEGER ordinary_count,
        coalesce(x.dropped_count,0)::INTEGER dropped_count
      FROM orig x FULL OUTER JOIN additions y USING(ticker,trade_date)""")
    exact=d.execute("""SELECT count(*),count(distinct(ticker,trade_date)),sum(major_count),sum(ordinary_count),
         count(*) FILTER(WHERE ordinary_count>20 OR json_array_length(try_cast(events AS JSON)) IS DISTINCT FROM major_count+ordinary_count)
         FROM final""").fetchone()
    counts=d.execute("SELECT kind,count(*),count(*) FILTER(WHERE major) FROM extra GROUP BY kind ORDER BY kind").fetchall()
    bad=d.execute("""SELECT count(*) FROM extra e ASOF LEFT JOIN sessions m ON e.public_on<m.trade_date
       WHERE m.trade_date IS NULL OR m.trade_date<>e.trade_date""").fetchone()[0]
    n=sum(c[1] for c in counts)
    major_days=[str(r[0]) for r in d.execute("SELECT DISTINCT trade_date FROM extra WHERE major ORDER BY trade_date").fetchall()]
    assert exact[0]==exact[1] and not exact[4] and not bad
    assert exact[2]+exact[3]==r["total_major"]+r["total_ordinary"]+n
    if not n:
        r.update(stage_c_verified=True,stage_c_input_sha256=a.input_sha,stage_c_new=0,stage_c_by_kind=[])
        promote(receipt,r);return r
    tmp=src.with_suffix(".stage_c.tmp")
    d.execute("COPY (SELECT * FROM final ORDER BY trade_date,ticker) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)",[str(tmp)])
    assert d.read_parquet(str(tmp)).count("*").fetchall()[0][0]==exact[0]
    old_sha=r["sha256"]
    tmp.replace(src)
    r.update(sha256=sha(src),event_rows=exact[0],total_major=exact[2],total_ordinary=exact[3],stage_c_prev_sha256=old_sha,
       stage_c_verified=True,stage_c_input_sha256=a.input_sha,stage_c_new=n,stage_c_by_kind=counts,stage_c_major_dates=major_days)
    promote(receipt,r);return r
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--frozen",type=Path,required=True);p.add_argument("--eligible",type=Path,required=True);p.add_argument("--cache",type=Path,required=True)
    p.add_argument("--month",action="append");a=p.parse_args()
    a.input_sha=sha(a.eligible)
    d=duckdb.connect(config={"threads":"1","memory_limit":"600MB","temp_directory":str(a.frozen/"spill"),"preserve_insertion_order":False})
    d.read_parquet(str(a.eligible)).create_view("eligible")
    d.read_parquet(str(a.cache/"parts/*.parquet"),union_by_name=True).project("trade_date").distinct().create_view("sessions")
    for (m,) in d.execute("SELECT distinct strftime(trade_date,'%Y_%m') m FROM eligible ORDER BY m").fetchall():
        if not a.month or m in a.month:
            r=apply(a,d,m);print(json.dumps({k:r.get(k) for k in ("month","sha256","stage_c_new","stage_c_by_kind")}),flush=True)
    from collections import Counter
    hist=[];s=Counter();m=Counter()
    for j in sorted((a.frozen/"monthly").glob("????_??.json")):
        r=json.loads(j.read_text());hist.append(r)
        for k,n,nm in r.get("stage_c_by_kind",[]):s[k]+=n;m[k]+=nm
    valid=all(r.get("stage_c_verified") and r.get("stage_c_input_sha256")==a.input_sha for r in hist if r["month"] in {v[0] for v in d.execute("SELECT distinct strftime(trade_date,'%Y_%m') m FROM eligible ORDER BY m").fetchall()})
    promote(a.frozen/"Stage_C_Reconciliation.json",dict(status="COMPLETE" if valid else "PARTIAL",source_sha256=a.input_sha,admitted=sum(s.values()),by_kind=s,major_by_kind=m,
      stock_dates_with_events=sum(x["event_rows"] for x in hist),events=sum(x["total_major"]+x["total_ordinary"] for x in hist),
      months=[r["month"] for r in hist if r.get("stage_c_new")]))
if __name__=="__main__":main()

