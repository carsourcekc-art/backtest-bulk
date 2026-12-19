#!/usr/bin/env python3
"""Private monthly news/catalyst enrichment. Run against prior validated event and master caches."""
import argparse, calendar, datetime as dt, hashlib, json, re, os
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import duckdb

def q(x): return "'" + str(x).replace("'","''") + "'"
def i(x): return '"' + str(x).replace('"','""') + '"'
def sha(p):
    with p.open("rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()
def promote(path,value):
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(value,indent=2)+"\n")
    tmp.replace(path)

# Material source-specific SEC disclosure items. 7.01 and 8.01 alone are not evidence of a particular outcome.
ITEMS={
"1.01":"Material agreement entered","1.02":"Material agreement terminated","1.03":"Bankruptcy or receivership",
"1.05":"Material cybersecurity incident","2.01":"Acquisition or disposition completed","2.02":"Results of operations and financial condition",
"2.03":"Direct financial obligation created","2.04":"Trigger under financial obligation","2.05":"Costs associated with exit activities",
"2.06":"Material impairment","3.01":"Listing compliance or delisting notice","3.02":"Unregistered equity sale disclosure",
"3.03":"Material modification to security holder rights","4.01":"Auditor change",
"4.02":"Nonreliance on prior financial statements or audit","5.01":"Change in control","5.02":"Officer or director change or compensation disclosure"}
NEG_ITEMS={"1.02","1.03","1.05","2.04","2.06","3.01","4.02"}
CLASSES=[
("FDA or regulatory decision",r"\b(fda|ema|regulator|regulatory).{0,45}(approval|approves|rejection|rejects|warning letter|clearance|clears|complete response letter)\b|\b(complete response letter|fda approval)\b"),
("Clinical trial development",r"\b(phase\s*(2b|3|iiib?|iib)|pivotal trial|clinical hold|failed primary endpoint|met (its |the )?primary endpoint|topline (data|results))\b"),
("Mergers and acquisitions",r"\b(merger agreement|acquisition agreement|tender offer|to acquire|agrees to (buy|acquire)|completes (the )?(acquisition|merger)|merger terminated)\b"),
("Contract or partnership",r"\b(awarded|wins|secures|signs|announces|terminates).{0,35}\b(major |exclusive |multi.year |commercial )?(contract|strategic partnership|licensing agreement|collaboration agreement)\b"),
("Earnings and guidance",r"\b(raises|cuts|withdraws|lowers|increases|revises|reaffirms).{0,22}\b(guidance|outlook|earnings forecast)\b|\b(quarterly|fourth.quarter|third.quarter|second.quarter|first.quarter).{0,22}\b(financial results|earnings results)\b"),
("Financing or dilution",r"\b(public offering|private placement|registered direct offering|at.the.market offering|equity financing|rights offering|debt restructuring|prices? (an? )?offering)\b"),
("Analyst action",r"\b(analyst|analysts|brokerage|price target|rating).{0,40}\b(upgrades?|downgrades?|raises?|cuts?|initiates?|lower[ss]?|boosts?)\b|\b(upgrades?|downgrades?|initiates?).{0,30}\b(to buy|to sell|to neutral|price target|from buy|from sell)\b"),
("Listing or bankruptcy",r"\b(delisting|delist|listing deficiency|listing compliance|trading suspension|chapter 11|bankruptcy filing|receivership)\b"),
("Management or auditor change",r"\b(ceo|cfo|chief executive officer|chief financial officer|auditor).{0,26}\b(resigns|steps down|terminated|dismissed|appointed|retires)\b|\b(appoints|names).{0,20}\b(new ceo|new cfo|new chief executive|new chief financial|new auditor)\b"),
("Legal or regulatory development",r"\b(fraud charges|regulatory enforcement|settles (the )?lawsuit|justice department sues|sec charges|consent decree|antitrust lawsuit|civil penalty)\b"),
("Financial restatement",r"\b(restates|restatement|non.reliance).{0,30}\b(earnings|financial|accounts|statements)\b"),
("Product recall",r"\b(product recall|medical device recall|drug recall|issues (a )?(voluntary )?recall)\b"),
("Insider transaction",r"\b(insider|director|ceo|cfo|chief executive).{0,30}\b(buys|sells|purchases).{0,26}\b(shares|stock)\b")
]

def make(con, name, rows):
    con.execute("CREATE TEMP TABLE "+name+" AS "+rows)

def common(args):
    base=Path(args.cache)
    cfg=json.loads((base/"index.json").read_text())
    months={}
    for rec in cfg["partitions"]:
        name=rec["partition"]
        months.setdefault(name[-7:],[]).append(str(base/"parts"/(name+".parquet")))
    manifest=json.loads(Path(args.manifest).read_text())
    variants=[]
    for s in manifest["inputs"]:
        p=Path(s["path"])
        if p.is_file():
            if sha(p)!=s["sha256"]: raise ValueError("Fixed archive checksum changed: "+p.name)
            variants.append(s)
    return months, variants, sorted({s["source"] for s in manifest["inputs"] if not Path(s["path"]).is_file()})

def sqlfile(con,name,path):
    con.read_parquet(str(path)).create_view(name,replace=True)

def run(x):
    a,month,parts,manifest,allparts=x
    base=Path(a.cache); out=Path(a.out); output=out/"monthly"/(month+".parquet")
    receipt=output.with_suffix(".json")
    if receipt.is_file() and output.is_file():
        r=json.loads(receipt.read_text())
        if r.get("output_sha256")==sha(output) and r.get("code_sha256")==sha(Path(__file__)): return r
    beg=dt.date.fromisoformat(month.replace("_","-")+"-01")
    end=beg.replace(day=calendar.monthrange(beg.year,beg.month)[1])
    start=beg-dt.timedelta(days=15)
    spill=out/"spill"/month; spill.mkdir(parents=True,exist_ok=True)
    d=duckdb.connect(config={"threads":"1","memory_limit":"620MB","temp_directory":str(spill),"preserve_insertion_order":False})
    d.read_parquet(parts,union_by_name=True).create_view("m")
    d.read_parquet(allparts,union_by_name=True).create_view("allm")
    sqlfile(d,"old",base/"events_month"/(month+".parquet"))
    sqlfile(d,"old_struct",base/"structured_month"/(month+".parquet"))
    sqlfile(d,"sp",base/"structured_month/_work/structured.parquet")
    sqlfile(d,"p",base/"events/production/pool/*.parquet")
    ws=Path(a.workspace)
    report=next(ws.glob("merge_work/parents/*/ALEA_integrated_filings.parquet"),None)
    reg=next(ws.glob("merge_work/parents/*/ALEA_filings_added.parquet"),None)
    if report: sqlfile(d,"alea",report)
    if reg: sqlfile(d,"registration",reg)
    day=f"DATE {q(beg)}"; stop=f"DATE {q(end)}"; first=f"DATE {q(start)}"
    mk=lambda name,s:make(d,name,s)
    # Use exact historical ticker and CIK on the eligible row for newly recovered SEC records.
    mk("stock","""SELECT ticker,trade_date::DATE trade_date,
      try_cast(regexp_replace(sec_cik::VARCHAR,'^0+','') as BIGINT) cik
      FROM m""")
    mk("sessions",f"""SELECT distinct trade_date::DATE trade_date FROM allm WHERE trade_date BETWEEN {first} AND {stop}""")
    textclass="CASE "+ " ".join(f"WHEN regexp_matches(lower(title),{q(p)}) THEN {q(k)}" for k,p in CLASSES)+" ELSE NULL END"
    mk("pool",f"""SELECT p.*, {textclass} enriched_cat,s.trade_date FROM
      (SELECT * FROM p WHERE eligible_on BETWEEN {first} AND {stop}) p
      ASOF INNER JOIN sessions s ON p.eligible_on<=s.trade_date
      WHERE s.trade_date>={day}
    """)
    # Publisher enrichment only from exact ticker/publication date/headline and the same source;
    # an alternate archive publisher can never be attached to an unrelated headline.
    md=[]
    for s in manifest:
        c=s["columns"]; p=s["path"]; cols=set(d.read_parquet(p).columns)
        pub=next((i(k) for k in ("publisher","provider") if k in cols),None)
        eid=next((i(k) for k in ("article_ticker_id","article_id","association_id","story_id","source_event_id","event_id") if k in cols),None)
        ts=next((i(k) for k in ("published_at_utc","published_at") if k in cols),None)
        if not (pub or eid or ts): continue
        md.append(f"""SELECT upper(trim({i(c['ticker'])}::VARCHAR)) ticker,try_cast({i(c['public'])} as DATE) public_on,
          trim({i(c['title'])}::VARCHAR) title,{q(s['source'])} AS source,
          nullif(trim({pub or 'NULL'}::VARCHAR),'') publisher, {eid or 'NULL'}::VARCHAR source_event_id,
          {ts or 'NULL'}::VARCHAR published_at
          FROM read_parquet({q(p)}) WHERE try_cast({i(c['public'])} as DATE) BETWEEN {first} AND {stop}""")
    if md:
        mk("metadata",f"""SELECT ticker,public_on,title,source,
          CASE WHEN count(distinct publisher)=1 THEN min(publisher) END publisher,
          CASE WHEN count(distinct source_event_id)=1 THEN min(source_event_id) END source_event_id,
          CASE WHEN count(distinct published_at)=1 THEN min(published_at) END published_at
          FROM ({" UNION ALL ".join(md)}) GROUP BY 1,2,3,4""")
    else: mk("metadata","SELECT NULL::VARCHAR ticker,NULL::DATE public_on,NULL::VARCHAR title,NULL::VARCHAR source,NULL::VARCHAR publisher,NULL::VARCHAR source_event_id,NULL::VARCHAR published_at WHERE false")
    d.execute("""CREATE TEMP VIEW originals AS
       SELECT ticker,trade_date,try_cast(j.value->>'date' AS DATE) public_on,
          j.value->>'category' original_category,j.value->>'headline' title,false structured
       FROM old,json_each(old.events::JSON) j
       UNION ALL SELECT ticker,trade_date,try_cast(j.value->>'date' AS DATE),
          j.value->>'category',j.value->>'headline',true
       FROM old_struct,json_each(old_struct.structured_events::JSON) j
    """)
    mk("prior", """SELECT DISTINCT ON(o.ticker,o.trade_date,o.public_on,o.title)
       o.ticker,o.trade_date,o.public_on,o.title,
       coalesce(p.enriched_cat,o.original_category) kind,
       coalesce(s.source,p.source,'legacy archive') AS source,
       CASE WHEN o.structured THEN s.source ELSE m.publisher END publisher,
       coalesce(s.source_event_id,m.source_event_id) source_event_id,m.published_at,
       coalesce(s.event_key,p.event_key,sha256(concat_ws('|',o.ticker,o.public_on::varchar,o.title))) event_id,
       (o.structured OR o.original_category<>'news' OR p.enriched_cat IS NOT NULL) major,
       coalesce(s.negative_candidate,p.negative_candidate,o.original_category='negative_candidate') negative,
       true prior
       FROM originals o
       LEFT JOIN pool p ON (o.ticker,o.trade_date,o.public_on,o.title)=(p.ticker,p.trade_date,p.public_on,p.title) AND NOT o.structured
       LEFT JOIN sp s ON (o.ticker,o.trade_date,o.public_on,o.title,o.original_category)=(s.ticker,s.eligible_on,s.public_on,s.title,s.kind) AND o.structured
       LEFT JOIN metadata m ON (p.ticker,p.public_on,p.title,p.source)=(m.ticker,m.public_on,m.title,m.source)
       ORDER BY o.ticker,o.trade_date,o.public_on,o.title,o.structured DESC,source_event_id
    """)
    look=out/"new_source_month"
    if a.recovered and (Path(a.recovered)/(month+".parquet")).exists():
        sqlfile(d,"extra",Path(a.recovered)/(month+".parquet"))
    else:
        extra=[]
        item_text="CASE code "+" ".join("WHEN "+q(k)+" THEN "+q(v) for k,v in ITEMS.items())+" END"
        item_codes=", ".join(q(k) for k in ITEMS)
        bad=", ".join(q(k) for k in NEG_ITEMS)
        if report:
            extra.append(f"""SELECT a.ticker,try_cast(a.filing_date AS DATE) public_on,try_cast(a.accepted_at_utc AS VARCHAR) published_at,
               lpad(regexp_replace(a.cik::VARCHAR,'^0+',''),10,'0') cik,replace(a.accession::VARCHAR,'-','') eid,
               'SEC via ALEA' AS source, {item_text} kind, 'Issuer filed Form '||a.form||', item '||code||': '||({item_text}) title,
               code IN ({bad}) negative, true ticker_pinned
               FROM (SELECT a.*,unnest(a.matched_tickers) ticker, unnest(string_split(a.sec_items,',')) unpaired FROM alea a) a
               CROSS JOIN LATERAL (SELECT unnest(string_split(a.sec_items,',')) code) v
               WHERE code IN ({item_codes}) AND try_cast(a.filing_date AS DATE) BETWEEN {first} AND {stop}
                 AND a.accepted_at_utc IS NOT NULL AND a.form in ('8-K','8-K/A')""".replace(", unnest(string_split(a.sec_items,',')) unpaired",""))
        if reg:
            extra.append(f"""SELECT ticker,try_cast(public_date_et AS DATE) public_on,try_cast(accepted_at_utc AS VARCHAR) published_at,
               lpad(regexp_replace(cik::VARCHAR,'^0+',''),10,'0'),replace(accession::VARCHAR,'-',''),'SEC via ALEA',
               'Registration or proposed financing',
               'Issuer filed Form '||normalized_form||' registration; not a completed financing',
               false,true FROM registration
               WHERE try_cast(public_date_et AS DATE) BETWEEN {first} AND {stop}
                 AND accepted_at_utc IS NOT NULL
                 AND regexp_full_match(normalized_form::VARCHAR,'[A-Z0-9/-]+')""")
        for k in ("cyber","auditor","management","restatement"):
            f=ws/"merge_work/source_queue/ziplime"/(k+"_events.parquet")
            if not f.is_file(): continue
            extra.append(f"""SELECT NULL::VARCHAR ticker,(knowledge_date AT TIME ZONE 'America/New_York')::DATE public_on,
               (knowledge_date AT TIME ZONE 'UTC')::VARCHAR published_at,lpad(regexp_replace(cik::VARCHAR,'^0+',''),10,'0'),
               replace(accession_no::VARCHAR,'-',''),'SEC via Ziplime',
               {item_text},'Issuer disclosed Form 8-K item '||code||': '||({item_text}),code IN ({bad}),false
               FROM read_parquet({q(f)}), LATERAL (SELECT item_code::VARCHAR code)
               WHERE not knowledge_estimated AND (knowledge_date AT TIME ZONE 'America/New_York')::DATE BETWEEN {first} AND {stop}
                 AND code IN ({item_codes})""")
        if extra:
            mk("structured_new",f"""WITH candidates AS ({" UNION ALL ".join(extra)}),
               qualified AS (
                SELECT c.*,s.trade_date FROM candidates c ASOF JOIN sessions s ON c.public_on<s.trade_date
                 WHERE regexp_full_match(c.eid,'[0-9]{{18}}') AND c.public_on IS NOT NULL
               )
               SELECT DISTINCT ON (s.ticker,s.trade_date,c.eid,c.kind)
               s.ticker,s.trade_date,c.public_on,c.title,c.kind,c.source,'SEC' publisher,c.eid source_event_id,c.published_at,
               sha256(concat_ws('|',s.ticker,c.eid,c.kind)) event_id,true major,c.negative,false prior
               FROM qualified c JOIN stock s ON c.trade_date=s.trade_date
                 AND ((c.ticker_pinned AND c.ticker=s.ticker AND (s.cik IS NULL OR s.cik=try_cast(c.cik as BIGINT)))
                   OR (NOT c.ticker_pinned AND s.cik=try_cast(c.cik as BIGINT)))
               WHERE c.public_on<s.trade_date AND s.trade_date>={day}
               ORDER BY s.ticker,s.trade_date,c.eid,c.kind,c.ticker_pinned DESC,c.source
            """)
        else: mk("structured_new","SELECT * FROM prior WHERE false")
        mk("extra", """SELECT * FROM structured_new
              UNION ALL
              SELECT p.ticker,p.trade_date,p.public_on,p.title,p.enriched_cat,p.source,m.publisher,m.source_event_id,m.published_at,
                 p.event_key,true,p.negative_candidate,false
              FROM pool p JOIN stock s USING(ticker,trade_date)
              LEFT JOIN metadata m USING(ticker,public_on,title,source)
              WHERE p.enriched_cat IS NOT NULL
           """)
    # Stable identity for SEC filing item, otherwise normalize superficial headline variations.
    mk("kept", """WITH candidates AS (
          SELECT * FROM prior UNION ALL SELECT * FROM extra
        ), norm AS (
          SELECT *,case when source like 'SEC%' and regexp_full_match(replace(source_event_id,'-',''),'[0-9]{18}')
             then replace(source_event_id,'-','')||'|'||CASE WHEN kind='SEC earnings filing' THEN 'Results of operations and financial condition' ELSE kind END
             else regexp_replace(regexp_replace(lower(title),'[^a-z0-9]+',' ','g'),'^(reuters|pr newswire|business wire|globe newswire|accesswire) ','') end match_key
          FROM candidates
          WHERE public_on<trade_date AND trim(title)<>''
        )
        SELECT * EXCLUDE(match_key) FROM norm
        QUALIFY prior OR (count(*) FILTER(WHERE prior) OVER (PARTITION BY ticker,trade_date,match_key)=0
          AND row_number() OVER (PARTITION BY ticker,trade_date,match_key ORDER BY prior DESC,negative DESC,source,event_id)=1)""")
    missing=d.execute("""SELECT count(*) FROM (SELECT DISTINCT ticker,trade_date,public_on,title FROM originals
        EXCEPT SELECT ticker,trade_date,public_on,title FROM kept WHERE prior)""").fetchone()[0]
    if missing: raise ValueError(f"{month}: prior events disappeared ({missing})")
    roll=d.execute("""SELECT count(*),count(*) FILTER (WHERE prior),count(*) FILTER (WHERE NOT prior),
        count(*) FILTER (WHERE publisher IS NOT NULL),count(*) FILTER (WHERE major),
        count(*) FILTER (WHERE NOT major) FROM kept""").fetchone()
    bysource=d.execute("SELECT source,count(*),count(*) FILTER(WHERE NOT prior),count(*) FILTER(WHERE publisher IS NOT NULL) FROM kept GROUP BY source ORDER BY source").fetchall()
    bykind=d.execute("SELECT kind,count(*),count(*) FILTER(WHERE NOT prior) FROM kept GROUP BY kind ORDER BY kind").fetchall()
    mk("daily", """SELECT ticker,trade_date,
        to_json(list(struct_pack(date:=public_on,category:=kind,headline:=title,publisher:=publisher,source:=source,
           event_id:=event_id,source_event_id:=source_event_id,published_at:=published_at,major:=major,negative:=negative)
          ORDER BY major DESC,public_on DESC,event_id))::VARCHAR events,
        count(*) FILTER(WHERE major)::INTEGER major_count,
        count(*) FILTER(WHERE NOT major)::INTEGER ordinary_count
        FROM kept GROUP BY 1,2""")
    if d.execute("SELECT count(*) FROM daily WHERE ordinary_count>20 OR json_array_length(events)<>major_count+ordinary_count").fetchone()[0]:
        raise ValueError(month+" invalid count or ordinary cap")
    tmp=output.with_suffix(".tmp")
    d.execute("""COPY (SELECT d.*,greatest(0,coalesce(o.dropped_count,0)-(SELECT count(*) FROM kept k WHERE NOT k.prior
      AND k.ticker=d.ticker AND k.trade_date=d.trade_date AND k.source NOT LIKE 'SEC%'))::INTEGER dropped_count
      FROM daily d LEFT JOIN old o USING(ticker,trade_date) ORDER BY d.trade_date,d.ticker)
      TO ? (FORMAT PARQUET, COMPRESSION ZSTD)""",[str(tmp)])
    n=d.read_parquet(str(tmp)).count("*").fetchall()[0][0]
    if n!=d.execute("SELECT count(*) FROM daily").fetchone()[0]: raise ValueError("incomplete output")
    tmp.replace(output)
    r=dict(month=month, event_rows=n, all_events=roll[0],prior_events=roll[1],new_events=roll[2],publisher_events=roll[3],major_events=roll[4],ordinary_events=roll[5],
           by_source=bysource,by_category=bykind,old_events_missing=missing,output_sha256=sha(output),code_sha256=sha(Path(__file__)))
    promote(receipt,r); return r

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workspace",default=".")
    p.add_argument("--cache",required=True);p.add_argument("--manifest",required=True);p.add_argument("--out",required=True)
    p.add_argument("--recovered");p.add_argument("--month",action="append");p.add_argument("--workers",type=int,default=2)
    a=p.parse_args(); months,manifest,missing=common(a)
    if a.month and not set(a.month)<=months.keys(): raise ValueError("Unknown month")
    out=Path(a.out); (out/"monthly").mkdir(parents=True,exist_ok=True)
    # Use recorded global session dates, including neighboring months; when missing an input fail before publishing.
    jobs=[(a,month,months[month],manifest,[p for m in sorted(months) if (dt.date.fromisoformat(month.replace("_","-")+"-01")-dt.date.fromisoformat(m.replace("_","-")+"-01")).days in range(33) for p in months[m]]) for month in sorted(a.month or months)]
    with ProcessPoolExecutor(max_workers=a.workers) as ex:
        for r in ex.map(run,jobs):
            print(json.dumps({k:v for k,v in r.items() if not k.startswith("by_")}),flush=True)
    receipts=[json.loads(x.read_text()) for x in sorted((out/"monthly").glob("*.json"))]
    counts=Counter(); bysrc=Counter(); bykind=Counter()
    for r in receipts:
        counts.update({k:r[k] for k in ("event_rows","all_events","prior_events","new_events","publisher_events","major_events","ordinary_events","old_events_missing")})
        for source,total,new,publisher in r["by_source"]: bysrc.update({(source,"retained"):total,(source,"new"):new,(source,"publisher"):publisher})
        for k,total,new in r["by_category"]:bykind.update({(k,"retained"):total,(k,"new"):new})
    promote(out/"Catalyst_Reconciliation.json",dict(status="COMPLETE" if len(receipts)==len(months) else "PARTIAL",months=len(receipts),expected=len(months),counts=counts,
            by_source=[(s,k,n) for (s,k),n in sorted(bysrc.items())],by_category=[(s,k,n) for (s,k),n in sorted(bykind.items())],
            unavailable_raw_archives_preserved_through_validated_pool=missing))
if __name__=="__main__": main()

