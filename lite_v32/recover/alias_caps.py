"""Find review candidates where a blank ticker has the same daily tape as a covered alias."""
import argparse
from pathlib import Path
import duckdb

def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--parts',type=Path,required=True);p.add_argument('--caps',type=Path,required=True)
 p.add_argument('--out',type=Path,required=True)
 a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
 c=duckdb.connect(config={'threads':3,'memory_limit':'2GB','temp_directory':str(a.out/'spill'),'preserve_insertion_order':False})
 c.read_parquet(str(a.parts/'*.parquet'),union_by_name=True).create_view('stock')
 c.read_parquet(str(a.caps/'????_??.parquet')).create_view('caps')
 c.execute("""CREATE TABLE tape AS SELECT a.ticker,a.trade_date,b.cap,b.quality,b.category,nullif(try_cast(a.sec_cik AS BIGINT),0) cik, nullif(a.isin,'') isin,
   CASE WHEN a.open>0 AND a.high>0 AND a.low>0 AND a.close>0 AND a.volume>=100 AND a.high>a.low
    THEN hash(a.open::DOUBLE,a.high::DOUBLE,a.low::DOUBLE,a.close::DOUBLE,a.volume::BIGINT,a.price_basis) END signature
    FROM stock a JOIN caps b USING(ticker,trade_date)""")
 c.execute("""CREATE TABLE ratios AS WITH candidates AS (
  SELECT b.ticker missing_ticker,a.ticker size_alias,count(*) evidence_days,min(b.trade_date) first_match,max(b.trade_date) last_match,
  count(*) FILTER (WHERE a.quality='verified') verified_days,
  count(*) FILTER (WHERE b.cik IS NOT NULL AND a.cik IS NOT NULL AND a.cik<>b.cik) cik_conflicts,
  count(*) FILTER (WHERE b.isin IS NOT NULL AND a.isin IS NOT NULL AND a.isin<>b.isin) isin_conflicts
  FROM tape a JOIN tape b USING (trade_date,signature)
  WHERE a.ticker<>b.ticker AND a.cap IS NOT NULL AND b.cap IS NULL 
  GROUP BY 1,2 HAVING evidence_days>=20
  ), row_counts AS (
   SELECT ticker,count(*) FILTER (WHERE cap IS NULL AND signature IS NOT NULL) observations FROM tape GROUP BY 1
  )
  SELECT c.*, c.evidence_days::double/r.observations fraction_with_exact_match
  FROM candidates c JOIN row_counts r ON r.ticker=c.missing_ticker
  WHERE cik_conflicts=0 AND isin_conflicts=0
  QUALIFY row_number() OVER (PARTITION BY missing_ticker ORDER BY evidence_days DESC,verified_days DESC,size_alias)=1""")
 c.execute("COPY (SELECT * FROM ratios ORDER BY evidence_days DESC,missing_ticker) TO ? (HEADER)",[str(a.out/'Alias_Matches_For_Review.csv')])
 c.execute("""CREATE TABLE suggested AS
 SELECT b.ticker,b.trade_date,a.cap,a.category,a.ticker anchor_ticker,a.quality anchor_quality,
   'estimated_exact_price_volume_alias' quality
 FROM tape a JOIN tape b USING (trade_date,signature)
 JOIN ratios r ON r.missing_ticker=b.ticker AND r.size_alias=a.ticker
 WHERE a.cap IS NOT NULL AND b.cap IS NULL AND r.evidence_days>=40 AND r.fraction_with_exact_match>=0.80
  AND (a.cik IS NULL OR b.cik IS NULL OR a.cik=b.cik)
  AND (a.isin IS NULL OR b.isin IS NULL OR a.isin=b.isin)""")
 assert c.execute("SELECT count(*)=count(DISTINCT(ticker,trade_date)) FROM suggested").fetchone()[0]
 c.execute("COPY (SELECT * FROM suggested ORDER BY trade_date,ticker) TO ? (FORMAT parquet,COMPRESSION zstd)",[str(a.out/'Alias_Estimate_Candidates.parquet')])
 print(c.execute("SELECT count(*),count(distinct ticker), count(*) FILTER (WHERE anchor_quality='verified') FROM suggested").fetchone(),flush=True)
 print(c.execute("SELECT * FROM ratios ORDER BY evidence_days DESC LIMIT 15").fetchall(),flush=True)
if __name__=='__main__': main()
