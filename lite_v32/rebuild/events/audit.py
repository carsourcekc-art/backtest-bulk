"""Independently verify all frozen catalyst files and produce a CSV by month/source."""
import argparse,csv,json
from pathlib import Path
from rebuild import duckdb,sha,promote
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("frozen",type=Path);p.add_argument("--expected",type=int,default=73)
    a=p.parse_args()
    a.frozen.mkdir(exist_ok=True)
    allfiles=sorted((a.frozen/"monthly").glob("????_??.parquet"))
    if len(allfiles)!=a.expected:raise ValueError(f"Expected {a.expected} months; got {len(allfiles)}")
    d=duckdb.connect(config={"threads":"1","memory_limit":"510MB","temp_directory":str(a.frozen/"aud_spill"),"preserve_insertion_order":False})
    output=a.frozen/"Catalyst_Source_Coverage.csv";tmp=output.with_suffix(".tmp")
    summary={}
    with tmp.open("w",newline="") as fo:
        writer=csv.writer(fo)
        writer.writerow(("month","source","event_count","with_publisher","major_count","negative_candidate_count"))
        for f in allfiles:
            r=json.loads(f.with_suffix(".json").read_text())
            if r["sha256"]!=sha(f):raise ValueError(f.stem+" checksum mismatch")
            d.read_parquet(str(f)).create_view("raw",replace=True)
            q=d.execute("""SELECT count(*),count(distinct(ticker,trade_date)),sum(major_count),sum(ordinary_count),max(ordinary_count),
              count(*) FILTER(WHERE json_array_length(try_cast(events AS JSON)) IS DISTINCT FROM major_count+ordinary_count)
              FROM raw""").fetchone()
            if q[0]!=q[1] or q[0]!=r["event_rows"] or q[2]!=r["total_major"] or q[3]!=r["total_ordinary"] or (q[4] or 0)>20 or q[5]:
                raise ValueError(f.stem+" count/schema mismatch")
            d.execute("""CREATE TEMP VIEW unpacked AS SELECT ticker,trade_date,v.*
               FROM (SELECT ticker,trade_date,unnest(from_json(events,'[{"date":"DATE","category":"VARCHAR","headline":"VARCHAR","source":"VARCHAR","publisher":"VARCHAR","event_id":"VARCHAR","major":"BOOLEAN","negative":"BOOLEAN"}]')) v
               FROM raw)""") if not summary else d.execute("""CREATE OR REPLACE TEMP VIEW unpacked AS SELECT ticker,trade_date,v.*
               FROM (SELECT ticker,trade_date,unnest(from_json(events,'[{"date":"DATE","category":"VARCHAR","headline":"VARCHAR","source":"VARCHAR","publisher":"VARCHAR","event_id":"VARCHAR","major":"BOOLEAN","negative":"BOOLEAN"}]')) v
               FROM raw)""")
            evt=d.execute("""SELECT count(*), count(distinct(ticker,trade_date,event_id)),
               count(*) FILTER(WHERE date IS NULL OR date>=trade_date OR headline IS NULL OR trim(headline)=''
                    OR source IS NULL OR category IS NULL OR event_id IS NULL OR regexp_matches(lower(headline),'https?://|www\\.')),
               count(*) FILTER(WHERE publisher IS NOT NULL),count(*) FILTER(WHERE major) FROM unpacked""").fetchone()
            if evt[0]!=evt[1] or evt[2] or evt[0]!=(q[2] or 0)+(q[3] or 0) or evt[4]!=(q[2] or 0):
                raise ValueError(f.stem+" invalid, duplicate, or unavailable event "+repr(evt))
            for x in d.execute("""SELECT source,count(*),count(*) FILTER(WHERE publisher IS NOT NULL),
                       count(*) FILTER(WHERE major),count(*) FILTER(WHERE negative)
              FROM unpacked GROUP BY source ORDER BY source""").fetchall():
                writer.writerow((f.stem,*x))
            summary[f.stem]=dict(stock_dates=q[0],major=q[2],ordinary=q[3],unique=evt[0],publisher_known=evt[3],bytes=f.stat().st_size)
            print(f.stem,"PASS",evt[0],flush=True)
    tmp.replace(output)
    totals={k:sum(r[k] or 0 for r in summary.values()) for k in ("stock_dates","major","ordinary","unique","publisher_known","bytes")}
    promote(a.frozen/"Catalyst_Independent_Validation.json",dict(status="PASS",months=len(summary),totals=totals,calendar=summary,source_coverage_sha256=sha(output)))
if __name__=="__main__":main()

