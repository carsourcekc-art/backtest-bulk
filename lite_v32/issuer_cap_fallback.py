"""Recover issuer size for unclassified share classes and ticker aliases."""
import argparse,concurrent.futures as cf,csv,json
from pathlib import Path
import duckdb
from expand_caps import q,category

def process(initial,parts,legacy,out):
 m=initial.stem
 sources=sorted(parts.glob('*'+m+'.parquet')); assert sources
 profiles=sorted(legacy.glob('*'+m+'_CONSOLIDATED_*.parquet')) if legacy else []
 with duckdb.connect(config={'threads':1,'memory_limit':'380MB','temp_directory':str(out/('spill_'+m)),'preserve_insertion_order':False}) as c:
  c.read_parquet([str(f) for f in sources],union_by_name=True).create_view('projected')
  c.read_parquet(str(initial)).create_view('caps')
  if profiles:
   c.read_parquet([str(f) for f in profiles],union_by_name=True).create_view('metadata')
  else:
   c.execute("CREATE VIEW metadata AS SELECT ticker,trade_date,NULL::VARCHAR company,NULL::VARCHAR quote_type FROM projected")
  c.execute(f"""CREATE TEMP TABLE allcaps AS
  WITH k AS (
   SELECT e.*, nullif(try_cast(b.sec_cik AS BIGINT),0) cik,
    CASE WHEN regexp_full_match(upper(trim(b.isin)), '[A-Z]{{2}}[A-Z0-9]{{9}}[0-9]') THEN upper(trim(b.isin)) END id,
    CASE WHEN p.quote_type='EQUITY' THEN nullif(trim(regexp_replace(upper(p.company),'[^A-Z0-9]+',' ','g')),'') END nm,
    p.quote_type,
    CASE WHEN regexp_full_match(e.ticker,'[A-Z0-9]+-P[A-Z]') THEN split_part(e.ticker,'-',1) END stem
   FROM caps e JOIN projected b USING (ticker,trade_date) LEFT JOIN metadata p USING (ticker,trade_date)
  ), equivalence AS (
   SELECT trade_date,ident,median(cap) val
   FROM k,
   LATERAL (SELECT unnest(list_filter([CASE WHEN cik IS NOT NULL THEN 'CIK:'||cik END,
      CASE WHEN id IS NOT NULL THEN 'ISIN:'||id END,CASE WHEN length(nm)>=12 THEN 'NAME:'||nm END],lambda s: s IS NOT NULL)) ident)
   WHERE cap IS NOT NULL
   GROUP BY 1,2
   HAVING max(cap)/min(cap)<=3
   AND (NOT starts_with(ident,'NAME:') OR count(distinct cik)<=1)
  ), linked AS (
   SELECT u.*, coalesce(i.val,ci.val,n.val,
     CASE WHEN other.cap>0 AND (u.cik IS NULL OR other.cik IS NULL OR u.cik=other.cik)
     AND (u.nm IS NULL OR other.nm IS NULL OR starts_with(u.nm,split_part(other.nm,' ',1)||' ')) 
     AND (u.quote_type IS NULL OR u.quote_type='EQUITY') 
     AND (other.quote_type IS NULL OR other.quote_type='EQUITY') THEN other.cap END) alternate,
    CASE WHEN i.val IS NOT NULL THEN 'issuer_estimate_same_isin'
     WHEN ci.val IS NOT NULL THEN 'issuer_estimate_same_cik'
     WHEN n.val IS NOT NULL THEN 'issuer_estimate_full_name'
     ELSE 'issuer_estimate_preferred_symbol' END match_quality
   FROM k u
   LEFT JOIN equivalence i ON i.trade_date=u.trade_date AND i.ident='ISIN:'||u.id AND u.cap IS NULL
   LEFT JOIN equivalence ci ON ci.trade_date=u.trade_date AND ci.ident='CIK:'||u.cik AND u.cap IS NULL
   LEFT JOIN equivalence n ON n.trade_date=u.trade_date AND n.ident='NAME:'||u.nm AND u.cap IS NULL
   LEFT JOIN k other ON other.trade_date=u.trade_date AND other.ticker=u.stem AND u.cap IS NULL
  ) SELECT ticker,trade_date,coalesce(cap,alternate) cap,
    CASE WHEN cap IS NULL AND alternate IS NOT NULL THEN match_quality ELSE quality END quality,
    {category('coalesce(cap,alternate)')} category,left_day,right_day
    FROM linked""")
  assert c.execute("SELECT count(*),count(DISTINCT(ticker,trade_date)) FROM allcaps").fetchone()==(n:=c.execute("SELECT count(*) FROM caps").fetchone()[0],n)
  assert c.execute("SELECT count(*) FROM caps a JOIN allcaps b USING(ticker,trade_date) WHERE a.cap IS NOT NULL AND (a.cap IS DISTINCT FROM b.cap OR a.quality<>b.quality)").fetchone()[0]==0
  p=out/initial.name; tmp=p.with_suffix('.tmp')
  c.execute(f"COPY (SELECT * FROM allcaps ORDER BY trade_date,ticker) TO {q(tmp)} (FORMAT PARQUET,COMPRESSION ZSTD)")
  tmp.replace(p)
  stats=c.execute("SELECT year(trade_date),category,quality,count(*),count(distinct ticker) FROM allcaps GROUP BY ALL ORDER BY 1,2,3").fetchall()
  print(m,n,sum(x[3] for x in stats if x[2].startswith('issuer_estimate')),flush=True)
def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--base',type=Path,required=True);p.add_argument('--parts',type=Path,required=True)
 p.add_argument('--expected-rows',type=int);p.add_argument('--legacy-profiles',type=Path);p.add_argument('--out',type=Path,required=True)
 a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
 files=sorted(a.base.glob('*.parquet')); assert files
 with cf.ThreadPoolExecutor(max_workers=4) as pool:
  for f in pool.map(lambda x:process(x,a.parts,a.legacy_profiles,a.out),files):pass
 with duckdb.connect(config={'threads':2}) as c:
  c.read_parquet(str(a.out/'????_??.parquet')).create_view('r')
  if a.expected_rows is not None: assert c.execute('SELECT count(*) FROM r').fetchone()[0]==a.expected_rows
  c.execute(f"""COPY (SELECT year(trade_date) AS calendar_year,category,quality,count(*) AS stock_dates,count(distinct ticker) AS distinct_tickers FROM r GROUP BY ALL ORDER BY 1,2,3) TO {q(a.out/'Market_Cap_Coverage.csv')} (HEADER)""")
  c.execute(f"""COPY (SELECT ticker,count(*) FILTER(WHERE cap IS NULL) AS missing_stock_dates,min(trade_date) FILTER(WHERE cap IS NULL) AS first_missing_date,max(trade_date) FILTER(WHERE cap IS NULL) AS last_missing_date,count(cap) AS assigned_stock_dates FROM r GROUP BY 1 HAVING count(cap)<count(*) ORDER BY 2 DESC,1) TO {q(a.out/'Unresolved_Market_Cap_Tickers.csv')} (HEADER)""")
  rows,verified,final,tickers,any_tickers,complete_tickers=c.execute("""SELECT sum(n),sum(v),sum(c),count(*),count(*) FILTER (WHERE c>0),count(*) FILTER (WHERE c=n)
  FROM (SELECT ticker,count(*) n,count(*) FILTER (WHERE quality='verified') v,count(cap) c FROM r GROUP BY 1)""").fetchone()
  (a.out/'Market_Cap_Summary.json').write_text(json.dumps(dict(stock_dates=rows,verified_dates=verified,classified_dates=final,unresolved_dates=rows-final,coverage_pct=round(100*final/rows,4),tickers=tickers,tickers_with_classification=any_tickers,tickers_fully_classified=complete_tickers),indent=2)+'\n')
  print(c.execute('SELECT quality,count(*) FROM r GROUP BY 1 ORDER BY 1').fetchall(),flush=True)
if __name__=='__main__':main()
