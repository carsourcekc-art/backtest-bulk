"""Check exact-date Form 144, 13D and remaining structured FDA catalysts without mutating a release."""
import argparse,csv,gzip,json,re
from pathlib import Path
from rebuild import duckdb,sha,promote
def clean(x):return re.sub(r'https?://[^\s]+|www\.[^\s]+','',x or '').strip()
def inspect(a):
    out=a.out;out.mkdir(parents=True,exist_ok=True)
    files=sorted(a.projections.glob("*.parquet"))
    d=duckdb.connect(config={"memory_limit":"600MB","threads":"1","temp_directory":str(out/"spill"),"preserve_insertion_order":False})
    d.read_parquet(list(map(str,files)),union_by_name=True).create_view("f")
    cols=set(d.table("f").columns)
    sources=[]; source_stats={}
    def col(name,t="VARCHAR"): return name if name in cols else "NULL::"+t
    def pick(table,day,ids,cat,desc,source="FDA",negative="false",ident=None):
        n=col(table,"BIGINT"); pub=col(day,"DATE"); vs=col(ids,"VARCHAR[]")
        if table not in cols: return
        opt=ident or "v"
        sources.append(f"""SELECT ticker,trade_date,CAST({pub} AS DATE) public_on,{cat} kind,{desc} title,
          '{source}' AS source,'{source}' publisher,{opt} source_event_id,true major,{negative} negative
          FROM f,LATERAL (SELECT {vs}[1] v)
          WHERE {n}=1 AND len({vs})=1 AND {pub}<trade_date AND v IS NOT NULL AND length(trim(v))>2""")
        source_stats[table]=d.execute(f"SELECT count(*),sum({n}),count(*) FILTER(WHERE {n}=1 AND len({vs})=1 AND {pub}<trade_date AND {vs}[1] IS NOT NULL AND length(trim({vs}[1]))>2) FROM f WHERE {n}>0").fetchone()
    pick("fda_warning_public_notice_count","fda_warning_latest_posted_on","fda_warning_recipient_ids",
        "'FDA warning letter'","'FDA publicly posted a warning letter associated with this issuer'",negative="true",
        ident="v||':'||fda_warning_latest_posted_on::VARCHAR")
    pick("fda_crl_public_disclosure_count","fda_crl_public_disclosure_latest","fda_crl_public_disclosure_products",
        "'FDA complete response letter'","'Company disclosed an FDA complete response letter regarding '||v",negative="true",
        ident="sha256(concat_ws('|','CRL',ticker,fda_crl_public_disclosure_latest::VARCHAR,v))")
    pick("fda_food_public_recalls_new","fda_food_recall_latest_disclosure","fda_food_recall_source_urls",
        "'FDA food recall'","'FDA posted a food recall notice involving this issuer'",negative="true",
        ident="sha256(v)")
    pick("fda_reference_interchangeable_competitor_products","fda_reference_interchangeable_announcement_date","fda_reference_interchangeable_competitor_names",
        "'FDA interchangeability decision'","'FDA publicly announced interchangeability for competing product '||v",
        ident="sha256(concat_ws('|','INTERCHANGEABLE',ticker,fda_reference_interchangeable_announcement_date::VARCHAR,v))")
    # One independently dated FDA bulletin may list several related products.
    needed={'fda_reference_interchangeable_competitor_products','fda_reference_interchangeable_competitor_names','fda_reference_interchangeable_announcement_date','fda_reference_interchangeable_source_urls'}
    if needed<=cols:
        sources.append("""SELECT ticker,trade_date,fda_reference_interchangeable_announcement_date,
          'FDA interchangeability decision',
          'FDA publicly announced interchangeability for competing products '||array_to_string(fda_reference_interchangeable_competitor_names,', '),
          'FDA','FDA',sha256(fda_reference_interchangeable_source_urls[1]),true,false
          FROM f
          WHERE fda_reference_interchangeable_competitor_products>1
            AND len(fda_reference_interchangeable_competitor_names)=fda_reference_interchangeable_competitor_products
            AND len(fda_reference_interchangeable_source_urls)=1
            AND regexp_matches(fda_reference_interchangeable_source_urls[1],'^https://www[.]fda[.]gov/')
            AND fda_reference_interchangeable_announcement_date<trade_date""")
    for cat,arr,day,n in [("Form 144","form144_proposed_common_sale_accessions","form144_latest_public_filing_date","form144_proposed_common_sale_notice_count"),("Schedule 13D","sec_13d_source_accessions","sec_13d_latest_source_filing_available_on","sec_13d_initial_issuer_filings_new")]:
        if arr not in cols or day not in cols:continue
        val=col("form144_largest_reported_proposal_usd","DOUBLE") if cat=="Form 144" else "NULL"
        d.execute(f"""CREATE OR REPLACE TEMP TABLE access_{'form144' if cat=='Form 144' else 'own'} AS
          SELECT ticker,trade_date,CAST({day} AS DATE) baseline_date,trim(v) accession,
             CASE WHEN len({arr})=1 THEN {val}::DOUBLE END one_reported_largest_proposal
          FROM f,LATERAL (SELECT unnest({arr}) v)
          WHERE regexp_full_match(trim(v),'[0-9]{{10}}-[0-9]{{2}}-[0-9]{{6}}')
            AND {day}<trade_date AND {day}>=trade_date-14
          """)
    try: legit=d.execute("SELECT * EXCLUDE(baseline_date) FROM access_form144 UNION ALL SELECT * EXCLUDE(baseline_date) FROM access_own").fetchall()
    except duckdb.Error: legit=[]
    accession_need={x[2] for x in legit}
    by_index={}
    for g in sorted(a.sec_index.glob("????q?.gz")):
        with gzip.open(g,"rb") as fh:
            for line in fh:
                head,sep,tail=line.rstrip().rpartition(b"/")
                if not sep or not tail.endswith(b".txt"):continue
                ac=tail[:-4].decode("ascii","ignore")
                if ac not in accession_need:continue
                types=head.decode("latin1").split('|')
                if len(types)!=5:continue
                form,dated=types[2].strip().upper(),types[3].strip()
                if form not in {"144","144/A","SC 13D","SC 13D/A","SCHEDULE 13D","SCHEDULE 13D/A"}:continue
                entry=(form,dated)
                if ac in by_index and by_index[ac]!=entry:by_index[ac]=None
                else:by_index[ac]=entry
    d.execute("CREATE TEMP TABLE accession_index(accession VARCHAR,form VARCHAR,public_on DATE)")
    if by_index:
        af=out/"official_accessions.csv"
        with af.open("w",newline="") as fout:
            w=csv.writer(fout);w.writerow(("accession","form","public_on"))
            for ac,e in sorted(by_index.items()):
                if e:w.writerow((ac,*e))
        d.execute("INSERT INTO accession_index SELECT * FROM read_csv(?)",[str(af)])
    for cname,flag in (("access_form144","144"),("access_own","13D")):
        try: d.table(cname)
        except duckdb.Error: continue
        base=cname
        if flag=="144":
            sql=f"""SELECT u.ticker,u.trade_date,x.public_on,'Form 144 proposed sale notice' kind,
               'SEC Form '||x.form||' reported a proposed common stock sale; not a completed sale'
                ||CASE WHEN u.one_reported_largest_proposal>0 THEN '; reported proposal value '||format('{{:,.0f}}',u.one_reported_largest_proposal) ELSE '' END title,
               'SEC Form 144' AS source,'SEC' publisher,u.accession source_event_id,false major,false negative
               FROM {base} u JOIN accession_index x USING(accession)
               WHERE x.form in ('144','144/A') AND x.public_on<=u.baseline_date AND x.public_on<u.trade_date AND x.public_on>=u.trade_date-14"""
        else:
            sql=f"""SELECT u.ticker,u.trade_date,x.public_on,
                CASE WHEN ends_with(x.form,'/A') THEN 'Schedule 13D amendment' ELSE 'Initial Schedule 13D disclosure' END kind,
                CASE WHEN ends_with(x.form,'/A') THEN 'SEC received an amendment to a previously reported Schedule 13D position'
                     ELSE 'SEC received an initial Schedule 13D beneficial ownership disclosure' END title,
                'SEC Schedule 13D' AS source,'SEC' publisher,u.accession source_event_id,NOT ends_with(x.form,'/A') major,false negative
               FROM {base} u JOIN accession_index x USING(accession)
               WHERE contains(x.form,'13D') AND x.public_on<=u.baseline_date AND x.public_on<u.trade_date AND x.public_on>=u.trade_date-14"""
        if flag=="144":
            # Prior files already matched immutable accession and exact publication date where
            # only one accession was present. Retain that supported date when index misses;
            # leave multiple/date ambiguous records to exact accession comparison.
            sql+=f""" UNION ALL SELECT u.ticker,u.trade_date,u.baseline_date,'Form 144 proposed sale notice',
                'SEC Form 144 reported a proposed common stock sale; not a completed sale'||
                   CASE WHEN u.one_reported_largest_proposal>0 THEN '; reported proposal value '||format('{{:,.0f}}',u.one_reported_largest_proposal) ELSE '' END,
                'SEC Form 144','SEC',u.accession,false,false FROM {base} u
                ANTI JOIN accession_index x USING(accession)
                SEMI JOIN (SELECT ticker,trade_date FROM f WHERE len(form144_proposed_common_sale_accessions)=1 AND form144_proposed_common_sale_notice_count=1) single USING(ticker,trade_date)"""
        source_stats[cname]=d.execute(f"SELECT count(*),count(distinct accession),count(*) FILTER(WHERE x.accession IS NOT NULL) FROM {base} u LEFT JOIN accession_index x USING(accession)").fetchone()
        sources.append(sql)
    sq=" UNION ALL ".join(sources)
    if not sq:raise ValueError("No original structured data projected")
    d.execute(f"""CREATE TEMP TABLE cand AS SELECT * REPLACE(trim(regexp_replace(title,'https?://[^[:space:]]+|www\\.[^[:space:]]+','','gi')) AS title),
      sha256(concat_ws('|',ticker,source,source_event_id)) event_id
      FROM ({sq}) QUALIFY row_number() OVER(PARTITION BY ticker,source,source_event_id ORDER BY trade_date,public_on,kind)=1""")
    d.execute("COPY (SELECT * FROM cand ORDER BY trade_date,ticker) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)",[str(out/"eligible.parquet")])
    types=d.execute("SELECT strftime(trade_date,'%Y_%m'), kind,count(*),count(*) FILTER(WHERE major) FROM cand GROUP BY ALL ORDER BY ALL").fetchall()
    diffs=[]
    for month in sorted({r[0] for r in types}):
        old=a.frozen/"monthly"/(month+".parquet")
        if not old.exists():continue
        d.read_parquet(str(old)).create_view("old",replace=True)
        d.execute(f"""CREATE OR REPLACE TEMP TABLE quarter AS SELECT * FROM cand WHERE strftime(trade_date,'%Y_%m')='{month}'""")
        d.execute("""CREATE OR REPLACE TEMP TABLE probed AS
          SELECT q.*,coalesce(d.ordinary_count,0) old_ordinary,e.j->>'source_event_id' seen_id,e.j->>'headline' seen_title
          FROM quarter q
          LEFT JOIN old d USING(ticker,trade_date)
          LEFT JOIN LATERAL (SELECT value j FROM json_each(d.events::JSON)
             WHERE regexp_replace(value->>'source_event_id','-','','g')=regexp_replace(q.source_event_id,'-','','g')
                OR (value->>'date')::DATE=q.public_on AND
                   trim(regexp_replace(lower(value->>'headline'),'[^[:alnum:]]+',' ','g'))=
                   trim(regexp_replace(lower(q.title),'[^[:alnum:]]+',' ','g'))
          ) e ON true
          QUALIFY row_number() OVER(PARTITION BY q.ticker,q.trade_date,q.event_id ORDER BY e.j IS NOT NULL DESC)=1
        """)
        rows=d.execute("""WITH ranked AS (
            SELECT *,row_number() OVER(PARTITION BY ticker,trade_date,major ORDER BY public_on DESC, event_id) seq
            FROM probed WHERE seen_title IS NULL
         )
         SELECT kind,count(*),count(*) FILTER(WHERE major OR seq<=20-old_ordinary),
           count(*) FILTER(WHERE major)
         FROM ranked GROUP BY kind ORDER BY kind""").fetchall()
        diffs.extend((month,*r) for r in rows)
    promote(out/"Eligibility_And_Incremental_Audit.json",dict(projected_partitions=len(files),source_stats=source_stats,eligible_by_month=types,theoretical_current_increment=diffs,
      new_exact_candidates=sum(x[2] for x in diffs),after_cap=sum(x[3] for x in diffs),major=sum(x[4] for x in diffs)))
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--projections",type=Path,required=True);p.add_argument("--sec-index",type=Path,required=True)
    p.add_argument("--frozen",type=Path,required=True);p.add_argument("--out",type=Path,required=True)
    inspect(p.parse_args())
if __name__=="__main__":main()

