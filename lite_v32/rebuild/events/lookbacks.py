#!/usr/bin/env python3
"""Accumulate point-in-time catalyst windows without expanding the event JSON into future rows."""
import argparse, datetime as dt, functools, time, json
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from rebuild import duckdb,sha,promote,q
def begin(m): return dt.date.fromisoformat(m.replace("_","-")+"-01")
def before(m): return (begin(m)-dt.timedelta(days=89)).strftime("%Y_%m")
def worked(job):
    a,month,part_files,event_files,first_month=job
    out=a.out
    dest=out/(month+".parquet")
    receipt=dest.with_suffix(".json")
    code_hash=sha(Path(__file__))
    if dest.exists() and receipt.exists():
        r=json.loads(receipt.read_text())
        if r.get("code_sha256")==code_hash and r.get("sha256")==sha(dest): return r
    cut=begin(month); start=max(begin(first_month),cut-dt.timedelta(days=89))
    limit=(cut.replace(day=28)+dt.timedelta(days=6)).replace(day=1)
    spill=out/"spill"/month;spill.mkdir(parents=True,exist_ok=True)
    d=duckdb.connect(config={"threads":"1","memory_limit":"650MB","temp_directory":str(spill),"preserve_insertion_order":False})
    d.read_parquet(part_files,union_by_name=True).create_view("master")
    d.read_parquet(event_files,union_by_name=True).create_view("event_months")
    d.execute(f"""CREATE TEMP TABLE scanned AS
      SELECT p.ticker,p.trade_date::DATE trade_date,
       CASE WHEN regexp_full_match(upper(trim(p.isin::VARCHAR)),'[A-Z]{{2}}[A-Z0-9]{{9}}[0-9]') THEN 'I:'||upper(trim(p.isin::VARCHAR))
            WHEN try_cast(p.sec_cik AS BIGINT)>0 THEN 'C:'||try_cast(p.sec_cik AS BIGINT)::VARCHAR
            ELSE 'U:'||p.trade_date::DATE::VARCHAR END AS id,
       CASE WHEN p.price_basis='split_adjusted' AND try_cast(p.close AS DOUBLE)>0 AND isfinite(try_cast(p.close AS DOUBLE))
            THEN try_cast(p.close AS DOUBLE) END AS close_for_ratio,
       nullif(e.major_count,0) major_count
       FROM master p LEFT JOIN (SELECT ticker, trade_date, major_count FROM event_months WHERE major_count>0) e USING(ticker,trade_date)
       WHERE p.trade_date>=DATE {q(start)} AND p.trade_date<DATE {q(limit)}
    """)
    r=d.execute(f"""CREATE TEMP TABLE result AS
      WITH rolling AS (
        SELECT ticker,trade_date,id,close_for_ratio,
          sum(major_count) OVER (PARTITION BY ticker,id ORDER BY trade_date RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW)::INTEGER major_catalysts_7d,
          sum(major_count) OVER (PARTITION BY ticker,id ORDER BY trade_date RANGE BETWEEN INTERVAL 29 DAYS PRECEDING AND CURRENT ROW)::INTEGER major_catalysts_30d,
          sum(major_count) OVER (PARTITION BY ticker,id ORDER BY trade_date RANGE BETWEEN INTERVAL 89 DAYS PRECEDING AND CURRENT ROW)::INTEGER major_catalysts_90d,
          max(trade_date) FILTER (WHERE major_count>0) OVER (PARTITION BY ticker,id ORDER BY trade_date RANGE BETWEEN INTERVAL 89 DAYS PRECEDING AND CURRENT ROW) latest
          FROM scanned
      )
      SELECT r.ticker,r.trade_date,major_catalysts_7d,major_catalysts_30d,major_catalysts_90d,
       CASE WHEN NOT starts_with(r.id,'U:') AND s.close_for_ratio IS NOT NULL
            AND isfinite(100*(r.close_for_ratio/s.close_for_ratio-1)) THEN 100*(r.close_for_ratio/s.close_for_ratio-1) END price_change_since_major_catalyst_pct
      FROM rolling r LEFT JOIN (SELECT ticker,trade_date,id,close_for_ratio FROM scanned WHERE major_count>0) s
       ON r.ticker=s.ticker AND r.id=s.id AND r.latest=s.trade_date
      WHERE r.trade_date>=DATE {q(cut)} AND r.latest IS NOT NULL
    """)
    check=d.execute("""SELECT count(*),count(distinct(ticker,trade_date)),count(major_catalysts_7d),
     count(major_catalysts_30d),count(major_catalysts_90d), count(price_change_since_major_catalyst_pct),
     count(*) FILTER (WHERE coalesce(major_catalysts_7d,0)>coalesce(major_catalysts_30d,0)
       OR coalesce(major_catalysts_30d,0)>coalesce(major_catalysts_90d,0))
     FROM result""").fetchone()
    if check[0]!=check[1] or check[6] or check[0]!=check[4]: raise ValueError(month+" inconsistent catalyst windows")
    tmp=dest.with_suffix(".tmp")
    d.execute("COPY (SELECT * FROM result ORDER BY trade_date,ticker) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)",[str(tmp)])
    if d.read_parquet(str(tmp)).count("*").fetchall()[0][0]!=check[0]: raise ValueError(month+" incomplete export")
    tmp.replace(dest)
    r=dict(month=month,rows=check[0],lookback_7d=check[2],lookback_30d=check[3],lookback_90d=check[4],price_change=check[5],sha256=sha(dest),code_sha256=code_hash)
    promote(receipt,r)
    return r
def retry(job):
    for n in range(3):
        try: return worked(job)
        except Exception as e:
            if n==2: raise
            print(f"retry {job[1]}: {e}",flush=True)
            time.sleep(5*(n+1))
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cache",type=Path,required=True);p.add_argument("--events",type=Path,required=True);p.add_argument("--out",type=Path,required=True)
    p.add_argument("--workers",type=int,default=2);p.add_argument("--month",action="append");p.add_argument("--wait",type=int,default=10000)
    a=p.parse_args()
    idx=json.loads((a.cache/"index.json").read_text())
    files={}
    for f in idx["partitions"]:
        name=f["partition"]
        files.setdefault(name[-7:],[]).append(str(a.cache/"parts"/(name+".parquet")))
    todo=set(a.month or files); started=time.monotonic()
    first=min(files); a.out.mkdir(parents=True,exist_ok=True)
    with ProcessPoolExecutor(max_workers=a.workers) as pool:
        futures={}
        while todo or futures:
            for m in sorted(todo):
                if len(futures)>=a.workers:break
                window=[p for p in sorted(files) if before(m)<=p<=m]
                evt=[a.events/(p+".parquet") for p in window]
                if all(p.is_file() and p.with_suffix(".json").is_file() for p in evt):
                    job=(a,m,[f for p in window for f in files[p]],list(map(str,evt)),first)
                    futures[pool.submit(retry,job)]=m
                    todo.remove(m)
            completed=[f for f in futures if f.done()]
            for f in completed:
                print(json.dumps(f.result()),flush=True)
                del futures[f]
            if todo and time.monotonic()-started > a.wait and not futures: raise RuntimeError("catalyst input unavailable for "+", ".join(sorted(todo)))
            if todo or futures:time.sleep(1)
    outputs=[json.loads(f.read_text()) for f in sorted(a.out.glob("????_??.json"))]
    promote(a.out/"lookback_reconciliation.json",dict(months=len(outputs),expected=len(files),
      counts={k:sum(x[k] for x in outputs) for k in ("rows","lookback_7d","lookback_30d","lookback_90d","price_change")},
      timing="Counts use 7/30/90 calendar days inclusive through the eligible session; blank means no verified major event. Uses same historical ticker and security ISIN (or issuer CIK if ISIN unavailable); when both missing only same-session event counts. Price return uses two finite split-only adjusted closes on the same basis from first eligible session close through current close, not future returns or historical absolute prices."))
if __name__=="__main__": main()

