#!/usr/bin/env python3
"""Supplement Lite event ledger with historically qualified corporate and insider source packages."""
import argparse,datetime as dt,os,re,time
from pathlib import Path
from rebuild import duckdb, q,sha,promote
import json
a=None
def source_pool(a):
    out=a.out
    pool=out/"supplement.parquet"
    ingress=a.base/"AlphaDojo_Events.parquet"
    regs=a.base/"reg_a/events.parquet"
    sec=a.workspace/"sec_work/out"
    form4=sec/"SEC_Filing_Disposition.parquet"
    trans=sec/"SEC_NONDERIV_TRANS.parquet"
    checks={p.name:sha(p) for p in [ingress,regs,form4,trans] if p.is_file()}
    rx=pool.with_suffix(".json")
    if pool.exists() and rx.exists():
        r=json.loads(rx.read_text())
        if r.get("inputs")==checks and r.get("sha256")==sha(pool):
            if r.get("code")==sha(Path(__file__)):return pool
            # Prior receipt pins identical source data. A classifier-only migration avoids
            # rescanning millions of already validated Form 4 transactions.
            if r.get("code")=="1dac7716b224ea60e7bfec4b4653bd6af571d2939aea85f55597a9fe77781665":
                mig=duckdb.connect(config={"threads":"1","memory_limit":"350MB","temp_directory":str(out/"spill")})
                mig.read_parquet(str(pool)).create_view("seed")
                tmp=pool.with_suffix(".tmp")
                mig.execute("""COPY (WITH v AS (
                   SELECT *,try_cast(replace(regexp_extract(title,'reported transaction value ([0-9,]+)',1),',','') as BIGINT) amt FROM seed
                 ) SELECT * EXCLUDE(amt) REPLACE (
                   CASE WHEN source='SEC Form 4' THEN
                     NOT contains(title,'10b5-1 plan') AND ((ends_with(source_event_id,':P') AND amt>=5000000) OR (ends_with(source_event_id,':S') AND amt>=20000000))
                     WHEN source='AlphaDojo Events' AND kind='Analyst action' THEN regexp_matches(lower(title),' (initiated|upgraded|downgraded) ')
                     ELSE major END AS major) FROM v) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)""",[str(tmp)])
                if mig.read_parquet(str(tmp)).count("*").fetchall()!=mig.execute("SELECT count(*) FROM seed").fetchall():raise ValueError("invalid migration")
                tmp.replace(pool)
                r.update(code=sha(Path(__file__)),sha256=sha(pool))
                promote(rx,r)
                return pool
    d=duckdb.connect(config={"threads":"1","memory_limit":"800MB","temp_directory":str(out/"spill"),"preserve_insertion_order":False})
    args=[]
    original_counts={}
    if ingress.is_file():
        d.read_parquet(str(ingress)).create_view("alpha")
        original_counts["AlphaDojo Events"]=d.execute("SELECT event_kind,event_category,disposition,count(*) FROM alpha GROUP BY ALL").fetchall()
        args.append("""SELECT matched_ticker ticker,eligible_day::DATE trade_date,source_day::DATE public_on,
          CASE WHEN event_kind='analyst' THEN 'Analyst action'
            WHEN event_category='financial_disclosure' THEN 'Financial results'
            WHEN event_category='buyback' THEN 'Share buyback disclosure'
            WHEN event_category='stock_split' THEN 'Stock split notice'
            WHEN event_category='ads_ratio_change' THEN 'ADS ratio change'
            ELSE 'Dividend or distribution' END kind,
          CASE WHEN event_kind='analyst' THEN
              concat_ws(' ', 'Analyst',nullif(trim(broker),''),case rating_action when 'reiterate' then 'reiterated' when 'initiate' then 'initiated'
               when 'upgrade' then 'upgraded' when 'downgrade' then 'downgraded' else nullif(rating_action,'') end,
               CASE WHEN rating IS NOT NULL THEN 'rating '||rating END,
               CASE WHEN price_target>0 THEN 'price target '||trim(trailing '.' from trim(trailing '0' from price_target::VARCHAR))||
                 coalesce(' '||currency,'')||coalesce(' ('||target_action||')','') END)
            WHEN event_category='financial_disclosure' THEN 'Reported financial results: '||description
            WHEN event_category='buyback' THEN 'Share buyback disclosure: '||description
            WHEN event_category='stock_split' THEN 'Stock split notice: '||description
            WHEN event_category='ads_ratio_change' THEN 'ADS ratio change: '||description
            ELSE 'Dividend or distribution: '||description END AS title,
          'AlphaDojo Events' AS source,coalesce(nullif(trim(broker),''),'AlphaDojo') publisher,event_id AS source_event_id,
          NULL::VARCHAR published_at, CASE WHEN event_kind='analyst' THEN coalesce(rating_action IN ('upgrade','downgrade','initiate'),false) ELSE event_category<>'dividend_or_distribution' END major,
          (rating_action='downgrade' OR target_action='cut') IS TRUE negative,
          try_cast(regexp_extract(matched_identity,'CIK:([0-9]+)',1) AS BIGINT) cik
          FROM alpha
          WHERE disposition='integrated' AND source_day<=safe_date AND safe_date<eligible_day
              AND (event_kind='analyst' AND (price_target>0 OR rating_action IS NOT NULL OR rating IS NOT NULL)
                   OR event_kind='corporate' AND event_category IN ('financial_disclosure','buyback','stock_split','ads_ratio_change','dividend_or_distribution') AND length(trim(description))>=4)
          """)
    if regs.is_file():
        d.read_parquet(str(regs)).create_view("rega")
        original_counts["SEC Regulation A"]=d.execute("SELECT document_category,count(*) FROM rega GROUP BY ALL").fetchall()
        args.append("""SELECT ticker,first_screen_date,filed_on,
           CASE WHEN document_category='offering_proposal_or_update' THEN 'Regulation A offering proposal or update'
            WHEN form_type='1-Z' THEN 'Regulation A exit report' ELSE 'Regulation A periodic report' END,
           'Issuer filed SEC Form '||form_type||CASE WHEN document_category='offering_proposal_or_update' THEN ' for an offering proposal or update; completion not confirmed'
            WHEN form_type='1-Z' THEN ' Regulation A exit report' ELSE ' periodic report' END,
           'SEC Regulation A','SEC',accession_number,NULL::VARCHAR,
           document_category='offering_proposal_or_update' OR form_type='1-Z',false,cik::BIGINT
           FROM rega WHERE regexp_full_match(form_type,'[A-Z0-9/-]+')
           """)
    if form4.is_file() and trans.is_file():
        d.read_parquet(str(form4)).create_view("fil")
        d.read_parquet(str(trans)).create_view("tx")
        if pool.exists():
            # The first validated pass already selected the same transaction/size criteria.
            # Restrict late priority-rule recalculation to those accessions to bound memory.
            oldsha=json.loads(rx.read_text()).get("sha256") if rx.exists() else None
            if oldsha == sha(pool):
                d.read_parquet(str(pool)).create_view("seed_pool")
                d.execute("""CREATE TEMP VIEW form4_candidate_fil AS SELECT f.* FROM fil f SEMI JOIN
                  (SELECT DISTINCT split_part(source_event_id,':',1) accession_number FROM seed_pool WHERE source='SEC Form 4') s USING(accession_number)""")
            else: d.execute("CREATE TEMP VIEW form4_candidate_fil AS SELECT * FROM fil")
        else: d.execute("CREATE TEMP VIEW form4_candidate_fil AS SELECT * FROM fil")
        original_counts["SEC Form 4"]=d.execute("SELECT count(*) FROM fil WHERE disposition='matched' AND document_type='4'").fetchall()
        args.append("""SELECT f.ticker,f.visible_trade_date,f.public_date,
           'Reported insider trade',
           'SEC Form 4 disclosed a reported nonderivative '||CASE WHEN t.trans_code='P' THEN 'purchase' ELSE 'sale' END||
            ' of '||format('{:,.0f}',sum(t.shares))||' shares, reported transaction value '||format('{:,.0f}',sum(t.shares*t.px))||
            CASE WHEN f.aff10b5one='1' THEN ' under an indicated Rule 10b5-1 plan' ELSE '' END,
           'SEC Form 4','SEC',f.accession_number||':'||t.trans_code,NULL::VARCHAR,
           coalesce(f.aff10b5one,'') NOT IN ('1','Y','TRUE') AND
             ((t.trans_code='P' AND sum(t.shares*t.px)>=5000000) OR
              (t.trans_code='S' AND sum(t.shares*t.px)>=20000000)),
           false,try_cast(f.issuercik AS BIGINT)
           FROM form4_candidate_fil f JOIN (SELECT accession_number,nonderiv_trans_sk, trans_code,
                   try_cast(trans_shares AS DOUBLE) shares,try_cast(trans_pricepershare AS DOUBLE) px,
                   direct_indirect_ownership='D' direct_holding,try_cast(shrs_ownd_folwng_trans AS DOUBLE) reported_holdings
                FROM tx WHERE trans_code IN ('P','S') AND coalesce(equity_swap_involved,'') NOT IN ('Y','1')
                  AND regexp_matches(lower(security_title),'common|ordinary|depositary shares')
                  AND (trans_acquired_disp_cd,trans_code) IN (('A','P'),('D','S'))) t USING(accession_number)
           WHERE f.disposition='matched' AND f.document_type='4' AND t.shares>0 AND t.px>0 AND isfinite(t.shares*t.px)
           GROUP BY f.ticker,f.visible_trade_date,f.public_date,f.accession_number,t.trans_code,f.issuercik,f.aff10b5one
           HAVING sum(t.shares*t.px)>=500000""")
    if not args:raise ValueError("No supplement archive available")
    for p,key in ((ingress,"AlphaDojo Events"),(regs,"SEC Regulation A"),(form4,"SEC Form 4")):
        if not p.is_file(): original_counts[key]="Archive unavailable"
    d.execute("""CREATE TEMP TABLE supp AS SELECT DISTINCT ON (ticker,source,source_event_id)
      ticker,trade_date,public_on,kind,trim(regexp_replace(title,'https?://[^[:space:]]+|www\\.[^[:space:]]+','','gi')) title,
      source,publisher,source_event_id,published_at,sha256(concat_ws('|',ticker,source,source_event_id)) event_id,major,negative,cik
      FROM ("""+ " UNION ALL ".join(args)+""")
      WHERE trade_date>public_on AND ticker IS NOT NULL
        AND source_event_id IS NOT NULL AND trim(title)<>'' AND trade_date BETWEEN DATE '2020-05-20' AND DATE '2026-05-19'
      ORDER BY ticker,source,source_event_id,trade_date,title""")
    tmp=pool.with_suffix(".tmp")
    d.execute("COPY (SELECT * FROM supp ORDER BY trade_date,ticker) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)",[str(tmp)])
    tmp.replace(pool)
    rows=d.execute("SELECT source,kind,count(*) FROM supp GROUP BY ALL ORDER BY ALL").fetchall()
    promote(rx,dict(inputs=checks,code=sha(Path(__file__)),sha256=sha(pool),source_inventory=original_counts,qualified=rows))
    return pool

def process(a,m,prior_m,parts,pool):
    src=a.base/"monthly"/(m+".parquet")
    out=a.out/"monthly"/src.name
    rec=out.with_suffix(".json")
    code=sha(Path(__file__))
    if out.exists() and rec.exists():
        r=json.loads(rec.read_text())
        if r.get("sha256")==sha(out) and r.get("code")==code: return r
    d=duckdb.connect(config={"threads":"1","memory_limit":"750MB","temp_directory": str(a.out/"spill"/m)})
    d.read_parquet(str(src)).create_view("archive")
    d.read_parquet(str(pool)).create_view("supp")
    d.read_parquet(parts,union_by_name=True).create_view("stock")
    start=dt.date.fromisoformat(m.replace("_","-")+"-01")
    stop=(start.replace(day=28)+dt.timedelta(days=6)).replace(day=1)
    d.execute(f"""CREATE TEMP TABLE supplement AS SELECT n.* FROM supp n
      JOIN stock s USING(ticker,trade_date)
      WHERE n.trade_date>=DATE {q(start)} AND n.trade_date<DATE {q(stop)}
       AND (n.cik IS NULL OR try_cast(s.sec_cik AS BIGINT) IS NULL OR n.cik=try_cast(s.sec_cik AS BIGINT))""")
    bys=d.execute("SELECT source,kind,count(*) FROM supplement GROUP BY ALL ORDER BY ALL").fetchall()
    # Select only candidate ticker/dates from current and prior month before expanding JSON.
    hist=[str(src)]+([str(prior_m)] if prior_m else [])
    d.read_parquet(hist).create_view("archives")
    d.execute("""CREATE TEMP TABLE extant AS WITH keys AS (SELECT DISTINCT ticker FROM supplement),
     narrowed AS (SELECT x.* FROM archives x SEMI JOIN keys USING(ticker)),
     expanded AS (SELECT a.ticker,a.trade_date,a0.value j FROM narrowed a,json_each(a.events::JSON) a0
        WHERE EXISTS(SELECT 1 FROM supplement n WHERE n.ticker=a.ticker AND a.trade_date<=n.trade_date AND a.trade_date>=n.trade_date-7))
     SELECT ticker,trade_date,trim(regexp_replace(lower(j->>'headline'),'[^[:alnum:]]+',' ','g')) k,
      regexp_replace(j->>'source_event_id','-','','g') eid,
      j->>'category' kind
      FROM expanded
    """)
    # Avoid double counting a prior matching filing or same normalized headline. Do not infer text similarity across languages or delete originals.
    d.execute("""CREATE TEMP TABLE unique_new AS
       WITH n AS (SELECT *,trim(regexp_replace(lower(title),'[^[:alnum:]]+',' ','g')) k,
                    regexp_replace(source_event_id,'-','','g') eid FROM supplement)
       SELECT n.* EXCLUDE(k,eid) FROM n
       WHERE NOT EXISTS (
          SELECT 1 FROM extant x WHERE x.ticker=n.ticker AND x.trade_date<=n.trade_date AND x.trade_date>=n.trade_date-7
           AND ((n.k<>'' AND x.k=n.k) OR (x.eid=n.eid AND n.source LIKE 'SEC%'))
       )
       QUALIFY row_number() OVER(PARTITION BY ticker,trade_date,k ORDER BY major DESC,source,event_id)=1
    """)
    d.execute("""CREATE TEMP TABLE not_over_cap AS SELECT u.* FROM unique_new u LEFT JOIN archive a USING(ticker,trade_date)
      QUALIFY major OR row_number() OVER(PARTITION BY ticker,trade_date,major ORDER BY public_on DESC,event_id)
                            <=20-coalesce(a.ordinary_count,0)""")
    sums=d.execute("SELECT source,kind,count(*) FROM not_over_cap GROUP BY ALL ORDER BY ALL").fetchall()
    d.execute("""CREATE TEMP TABLE add AS SELECT ticker,trade_date,
      to_json(list(struct_pack(date:=public_on,category:=kind,headline:=title,publisher:=publisher,source:=source,event_id:=event_id,
        source_event_id:=source_event_id,published_at:=published_at,major:=major,negative:=negative)
        ORDER BY major DESC,public_on DESC,event_id))::VARCHAR events,
      count(*) FILTER(WHERE major)::INTEGER major_count,count(*) FILTER(WHERE NOT major)::INTEGER ordinary_count
      FROM not_over_cap GROUP BY 1,2
    """)
    d.execute("""CREATE TEMP VIEW final AS SELECT coalesce(x.ticker,y.ticker) ticker,coalesce(x.trade_date,y.trade_date) trade_date,
      CASE WHEN y.events IS NULL THEN x.events
           WHEN x.events IS NULL THEN y.events
           ELSE left(x.events,-1)||','||substr(y.events,2) END events,
       (coalesce(x.major_count,0)+coalesce(y.major_count,0))::INTEGER major_count,
       (coalesce(x.ordinary_count,0)+coalesce(y.ordinary_count,0))::INTEGER ordinary_count,
       coalesce(x.dropped_count,0)::INTEGER dropped_count
      FROM archive x FULL OUTER JOIN add y USING(ticker,trade_date)""")
    totals=d.execute("""SELECT count(*),count(distinct(ticker,trade_date)),sum(major_count),sum(ordinary_count),max(ordinary_count),
       count(*) FILTER(WHERE json_array_length(try_cast(events AS JSON)) IS DISTINCT FROM major_count+ordinary_count)
       FROM final""").fetchone()
    if totals[0]!=totals[1] or (totals[4] or 0)>20 or totals[5]:
        raise ValueError(m+" final events failed exact count / cap")
    oldrec=json.loads(src.with_suffix(".json").read_text())
    if sha(src)!=oldrec["output_sha256"]:raise ValueError(m+" source checksum changed or missing")
    # Finalize into a fresh frozen path. Keep phase A inputs immutable until use is verified.
    tmp=out.with_suffix(".tmp")
    d.execute("COPY (SELECT * FROM final ORDER BY trade_date,ticker) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)",[str(tmp)])
    if d.read_parquet(str(tmp)).count("*").fetchall()[0][0]!=totals[0]: raise ValueError("partial output")
    tmp.replace(out)
    r=dict(month=m,code=code,sha256=sha(out),base=oldrec["output_sha256"],event_rows=totals[0],
       total_major=totals[2],total_ordinary=totals[3],old_events_preserved=oldrec["all_events"],
       extra_eligible=bys,extra_admitted=sums)
    promote(rec,r)
    return r

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--base",type=Path,required=True);p.add_argument("--cache",type=Path,required=True);p.add_argument("--out",type=Path,required=True)
    p.add_argument("--workspace",type=Path,default=Path("."))
    p.add_argument("--month",action="append");p.add_argument("--retire-stage-a",action="store_true")
    a=p.parse_args()
    (a.out/"monthly").mkdir(parents=True,exist_ok=True);(a.out/"spill").mkdir(parents=True,exist_ok=True)
    pool=source_pool(a)
    parts={}
    for f in json.loads((a.cache/"index.json").read_text())["partitions"]:
        n=f["partition"];parts.setdefault(n[-7:],[]).append(str(a.cache/"parts"/(n+".parquet")))
    for m in sorted(a.month or parts):
        d=dt.date.fromisoformat(m.replace("_","-")+"-01");p=(d-dt.timedelta(1)).strftime("%Y_%m")
        origin=a.base/"monthly"/(m+".parquet")
        final=a.out/"monthly"/origin.name
        done=final.with_suffix(".json")
        if done.is_file() and final.is_file():
            r=json.loads(done.read_text())
            if r.get("sha256")==sha(final) and r.get("code")==sha(Path(__file__)):
                if a.retire_stage_a and origin.exists(): origin.unlink()
                continue
        waited=time.monotonic()
        while not(origin.exists() and origin.with_suffix(".json").exists()):
            if time.monotonic()-waited>10000:raise RuntimeError(m+" phase A missing from staging")
            time.sleep(3)
        prior_m=a.out/"monthly"/(p+".parquet")
        if not prior_m.exists():prior_m=a.base/"monthly"/(p+".parquet")
        for n in range(3):
            try:
                r=process(a,m,prior_m if prior_m.exists() else None,parts[m],pool)
                print(json.dumps(r),flush=True)
                if a.retire_stage_a and r["sha256"]==sha(final): origin.unlink(missing_ok=True)
                break
            except Exception as e:
                if n==2: raise
                print(f"retry {m}: {e}",flush=True)
                time.sleep(5*(n+1))
    from collections import Counter
    hist=[json.loads(p.read_text()) for p in sorted((a.out/"monthly").glob("????_??.json"))]
    by=Counter(); elig=Counter()
    for rec in hist:
        for s,k,n in rec["extra_admitted"]:by.update({(s,k):n})
        for s,k,n in rec["extra_eligible"]:elig.update({(s,k):n})
    r=dict(months=len(hist),expected=len(parts),status="COMPLETE" if len(hist)==len(parts) else "PARTIAL",
       phase_b_candidate_breakdown=[(s,k,n) for (s,k),n in sorted(elig.items())],
       phase_b_additions=[(s,k,n) for (s,k),n in sorted(by.items())],phase_b_total_new_events=sum(by.values()),
       total_events=sum((x["total_major"] or 0)+(x["total_ordinary"] or 0) for x in hist),
       stock_dates_with_events=sum(x["event_rows"] for x in hist),
       source_proof=json.loads(pool.with_suffix(".json").read_text()))
    promote(a.out/"Final_Catalyst_Reconciliation.json",r)
if __name__=="__main__":main()

