"""Create a new cap overlay from a validated, fill-only recovery patch."""
import argparse
from pathlib import Path
import duckdb

def main():
 p=argparse.ArgumentParser(description=__doc__)
 for k in ('base','patch','out'):p.add_argument('--'+k,type=Path,required=True)
 a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
 with duckdb.connect(config={'threads':2,'memory_limit':'640MB','preserve_insertion_order':False}) as c:
  c.read_parquet(str(a.patch)).create_view('delta')
  expected=c.execute("SELECT count(*),count(DISTINCT(ticker,trade_date)) FROM delta").fetchall()[0]
  assert expected[0]==expected[1]
  n=0
  for f in sorted(a.base.glob('????_??.parquet')):
   m=f.stem; yr,mo=map(int,m.split('_'))
   c.read_parquet(str(f)).create_view('baseline',replace=True)
   c.execute(f"""CREATE OR REPLACE TEMP TABLE next AS
   SELECT b.ticker,b.trade_date,coalesce(b.cap,d.cap) cap,coalesce(d.quality,b.quality) quality,
   coalesce(d.category,b.category) category,b.left_day,b.right_day,d.ticker IS NOT NULL patched
   FROM baseline b LEFT JOIN (SELECT * FROM delta WHERE year(trade_date)={yr} AND month(trade_date)={mo}) d USING(ticker,trade_date)
   WHERE d.ticker IS NULL OR b.cap IS NULL""")
   r=c.execute("SELECT count(*),count(DISTINCT(ticker,trade_date)),count(*) FILTER (WHERE patched) FROM next").fetchall()[0]
   assert r[0]==r[1]==c.execute("SELECT count(*) FROM baseline").fetchall()[0][0]
   n+=r[2]
   dest=a.out/f.name; tmp=dest.with_suffix('.tmp')
   c.execute("COPY (SELECT * EXCLUDE(patched) FROM next ORDER BY trade_date,ticker) TO ? (FORMAT PARQUET, COMPRESSION zstd)",[str(tmp)]).fetchall()
   tmp.replace(dest)
  assert n==expected[0],(n,expected)
  print(f'Applied {n} fills to a separate overlay; no existing values changed',flush=True)
if __name__=='__main__':main()
