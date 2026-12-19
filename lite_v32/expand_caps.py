"""Produce monthly classification overlays for V32 without modifying inputs."""
import argparse,csv,json
from pathlib import Path
import duckdb

def q(p): return "'" + str(p).replace("'","''") + "'"
def category(x):
 return f"""CASE WHEN {x} IS NULL THEN 'Unresolved' WHEN {x}<50000000 THEN 'Nano' WHEN {x}<300000000 THEN 'Micro' WHEN {x}<2000000000 THEN 'Small' WHEN {x}<10000000000 THEN 'Mid' WHEN {x}<200000000000 THEN 'Large' ELSE 'Mega' END"""
def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--parts',type=Path,required=True)
 p.add_argument('--out',type=Path,required=True)
 p.add_argument('--expected-rows',type=int)
 a=p.parse_args()
 a.out.mkdir(parents=True,exist_ok=True)
 with duckdb.connect(config={'threads':4,'memory_limit':'2GB','temp_directory':str(a.out/'spill'),'preserve_insertion_order':False}) as c:
  src="read_parquet("+q(a.parts/'*.parquet')+", union_by_name=true)"
  cols={x[0] for x in c.execute('describe select * from '+src).fetchall()}
  def text(x): return f"nullif(upper(trim(try_cast({x} AS VARCHAR))), '')" if x in cols else 'NULL::VARCHAR'
  def num(x): return f"CASE WHEN isfinite(try_cast({x} AS DOUBLE)) AND try_cast({x} AS DOUBLE)>0 THEN try_cast({x} AS DOUBLE) END" if x in cols else 'NULL::DOUBLE'
  def join(*xs): return 'coalesce('+','.join(map(num,xs))+')'
  c.execute(f'''CREATE TABLE base AS SELECT ticker,trade_date::date d,
     CASE WHEN regexp_full_match({text('isin')},'[A-Z]{{2}}[A-Z0-9]{{9}}[0-9]') THEN {text('isin')} END id,
     try_cast({text('sec_cik')} AS UINTEGER) cik,
     {text('price_basis')} basis,{num('close')} px,
     {join('strict_market_cap_with_syncster','strict_market_cap_with_defeatbeta','strict_market_cap')} verified,
     {join('best_market_cap_with_syncster','best_market_cap_with_defeatbeta','best_market_cap','market_cap')} broad,
     CASE WHEN {text('best_market_cap_uses_later_data')}='FALSE' AND {text('best_market_cap_timing')} IN ('EARLIER HISTORICAL OBSERVATION','EARLIER REGULATORY SHARE DISCLOSURE','SAME TRADING DATE SUPPLIED BY SOURCE')
       THEN {num('best_market_cap')} END causal
     FROM {src}''')
  allrows=c.execute('SELECT count(*) FROM base').fetchone()[0]
  assert a.expected_rows is None or allrows==a.expected_rows
  assert c.execute('SELECT count(*) FROM (SELECT ticker,d FROM base GROUP BY 1,2 HAVING count(*)>1)').fetchone()[0]==0
  c.execute("""CREATE TABLE expanded AS
  WITH keyed AS (
   SELECT *, lag(d) over w prev_d, last_value(id IGNORE NULLS) over w prev_id,
    last_value(cik IGNORE NULLS) over w prev_cik
   FROM base WINDOW w AS (PARTITION BY ticker ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
  ), segment AS (
   SELECT *,sum(CASE WHEN d-prev_d>120 OR (id IS NOT NULL AND prev_id IS NOT NULL AND id<>prev_id)
     OR (id IS NULL AND cik IS NOT NULL AND prev_cik IS NOT NULL AND cik<>prev_cik) THEN 1 ELSE 0 END)
     over (PARTITION BY ticker ORDER BY d ROWS UNBOUNDED PRECEDING) episode
   FROM keyed
  ), src AS (
   SELECT *, CASE WHEN coalesce(verified,causal,broad) IS NOT NULL THEN
     struct_pack(d:=d,value:=coalesce(verified,causal,broad),px:=px,basis:=basis) END anchor
   FROM segment
  ), neighbor AS (
   SELECT ticker,d,verified,causal,broad,px,basis,
      last_value(anchor IGNORE NULLS) OVER (PARTITION BY ticker,episode ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) l,
      first_value(anchor IGNORE NULLS) OVER (PARTITION BY ticker,episode ORDER BY d ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) r
   FROM src
  ), estimate AS (
   SELECT *, CASE WHEN l IS NOT NULL AND r IS NOT NULL THEN
       exp(ln(l.value) + (ln(r.value)-ln(l.value))*(d-l.d)::DOUBLE/(r.d-l.d))
     WHEN l IS NOT NULL THEN l.value*CASE WHEN d-l.d<=90 AND basis=l.basis AND px/l.px BETWEEN 0.5 AND 2 THEN px/l.px ELSE 1 END
     WHEN r IS NOT NULL THEN r.value*CASE WHEN r.d-d<=90 AND basis=r.basis AND px/r.px BETWEEN 0.5 AND 2 THEN px/r.px ELSE 1 END END filled,
    CASE WHEN verified IS NOT NULL THEN 'verified'
     WHEN causal IS NOT NULL THEN 'dated_estimate'
     WHEN broad IS NOT NULL THEN 'existing_estimate_timing_unverified'
     WHEN l IS NOT NULL AND r IS NOT NULL THEN 'interpolated_uses_later_anchor'
     WHEN l IS NOT NULL THEN 'earlier_anchor_estimate'
     WHEN r IS NOT NULL THEN 'later_anchor_estimate'
     ELSE 'unresolved' END quality
   FROM neighbor
  )
  SELECT ticker,d,coalesce(verified,causal,broad,filled) cap,quality,
    verified, broad, CASE WHEN verified IS NULL AND causal IS NULL AND broad IS NULL THEN l.d END left_day,
    CASE WHEN verified IS NULL AND causal IS NULL AND broad IS NULL THEN r.d END right_day
  FROM estimate""")
  assert c.execute("""SELECT count(*) FROM expanded WHERE cap<=0 OR NOT isfinite(cap)
      OR (verified IS NOT NULL AND (verified IS DISTINCT FROM cap OR quality<>'verified'))
      OR (quality='interpolated_uses_later_anchor' AND NOT(left_day<d AND right_day>d))
      OR ((quality='unresolved')<>(cap IS NULL))""").fetchone()[0]==0
  print(c.execute("SELECT quality,count(*) FROM expanded GROUP BY 1 ORDER BY 1").fetchall(),flush=True)
  with (a.out/'Market_Cap_Coverage.csv').open('w',newline='') as f:
   w=csv.writer(f);w.writerow(['year','market_cap_category','market_cap_quality','stock_dates','distinct_tickers'])
   w.writerows(c.execute(f'SELECT year(d),{category("cap")},quality,count(*),count(distinct ticker) FROM expanded GROUP BY ALL ORDER BY 1,2,3').fetchall())
  with (a.out/'Unresolved_Market_Cap_Tickers.csv').open('w',newline='') as f:
   w=csv.writer(f);w.writerow(['ticker','missing_stock_dates','first_missing_date','last_missing_date','assigned_stock_dates'])
   w.writerows(c.execute("SELECT ticker,count(*) FILTER (WHERE cap IS NULL),min(d) FILTER (WHERE cap IS NULL),max(d) FILTER (WHERE cap IS NULL),count(cap) FROM expanded GROUP BY 1 HAVING count(cap)<count(*) ORDER BY 2 DESC,1").fetchall())
  months=c.execute("SELECT DISTINCT strftime(d,'%Y_%m') FROM expanded ORDER BY 1").fetchall()
  for (month,) in months:
   dst=a.out/(month+'.parquet')
   tmp=dst.with_suffix('.tmp')
   c.execute(f"""COPY (SELECT ticker,d trade_date,cap,quality,{category('cap')} category,left_day,right_day
     FROM expanded WHERE strftime(d,'%Y_%m')=? ORDER BY d,ticker) TO {q(tmp)} (FORMAT parquet, COMPRESSION zstd)""",[month])
   tmp.replace(dst)
  rows,verified,final,tickers,any_tickers,complete_tickers=c.execute("""SELECT sum(n),sum(v),sum(c),count(*),count(*) FILTER (WHERE c>0),count(*) FILTER (WHERE c=n)
  FROM (SELECT ticker,count(*) n,count(verified) v,count(cap) c FROM expanded GROUP BY 1)""").fetchone()
  (a.out/'Market_Cap_Summary.json').write_text(json.dumps(dict(stock_dates=rows,verified_dates=verified,classified_dates=final,unresolved_dates=rows-final,coverage_pct=round(100*final/rows,4),tickers=tickers,tickers_with_classification=any_tickers,tickers_fully_classified=complete_tickers),indent=2)+'\n')
if __name__=='__main__':main()
