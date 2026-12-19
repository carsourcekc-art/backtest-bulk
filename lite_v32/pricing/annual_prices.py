"""Price export. Input relation contracts documented in README. No dividends or network."""
import argparse, pathlib, json, duckdb
p=argparse.ArgumentParser()
p.add_argument("--prices",required=True);p.add_argument("--splits")
p.add_argument("--mode",choices=("normalize_raw","verified_split_passthrough"),default="normalize_raw")
p.add_argument("--out",required=True);p.add_argument("--asof",required=True)
a=p.parse_args()
out=pathlib.Path(a.out);out.mkdir(parents=True,exist_ok=True)
scratch=out/'spill';scratch.mkdir(exist_ok=True)
c=duckdb.connect(config={'threads':2,'memory_limit':'1GB','temp_directory':str(scratch)})
def assertok(sql):
 n=c.execute(sql).fetchone()[0]
 if n: raise ValueError(f'{n} invalid records: {sql}')
def path(x):return "'"+str(x).replace("'","''")+"'"
c.execute(f"CREATE VIEW p AS SELECT * FROM read_parquet({path(a.prices)},union_by_name=true)")
if a.mode=='normalize_raw':
 if not a.splits: raise ValueError('Raw normalization requires a verified split ledger')
 c.execute(f"CREATE VIEW e AS SELECT * FROM read_parquet({path(a.splits)},union_by_name=true)")
elif a.splits:
 raise ValueError('Prevent double adjustment: do not provide split input in passthrough mode')
else:
 c.execute("CREATE TEMP TABLE e(security_id VARCHAR,effective_date DATE,new_shares DOUBLE,old_shares DOUBLE,source VARCHAR)")
c.execute("CREATE TABLE cutoff(day DATE)")
c.execute("INSERT INTO cutoff VALUES (?::DATE)",[a.asof])
basis='raw_unadjusted' if a.mode=='normalize_raw' else 'split_adjusted'
assertok(f"SELECT count(*) FROM p WHERE trade_date IS NULL OR ticker IS NULL OR price_basis IS DISTINCT FROM '{basis}' OR trade_date>(SELECT day FROM cutoff)")
if a.mode=='normalize_raw':assertok("SELECT count(*) FROM p WHERE security_id IS NULL OR trim(security_id)=''")
assertok("SELECT count(*) FROM (SELECT security_id,trade_date FROM p WHERE security_id IS NOT NULL GROUP BY ALL HAVING count(*)>1)")
assertok("SELECT count(*) FROM (SELECT ticker,trade_date FROM p GROUP BY ALL HAVING count(*)>1)")
assertok("SELECT count(*) FROM p WHERE (open IS NOT NULL AND (not isfinite(open) OR open<=0)) OR (close IS NOT NULL AND (not isfinite(close) OR close<=0))")
assertok("SELECT count(*) FROM e WHERE security_id IS NULL OR trim(security_id)='' OR effective_date IS NULL OR new_shares IS NULL OR old_shares IS NULL OR NOT isfinite(new_shares) OR NOT isfinite(old_shares) OR new_shares<=0 OR old_shares<=0 OR source IS NULL OR trim(source)=''")
assertok("SELECT count(*) FROM (SELECT security_id,effective_date FROM e GROUP BY ALL HAVING count(DISTINCT new_shares::DOUBLE/old_shares)!=1)")
c.execute("""CREATE TEMP TABLE ladder AS
WITH uniq AS (SELECT security_id,effective_date,min(new_shares::DOUBLE/old_shares) ratio
 FROM e WHERE effective_date<=(SELECT day FROM cutoff) GROUP BY 1,2)
SELECT security_id,effective_date,exp(sum(ln(ratio)) OVER(PARTITION BY security_id
 ORDER BY effective_date DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) divisor
FROM uniq""")
assertok("SELECT count(*) FROM ladder WHERE not isfinite(divisor) OR divisor<=0")
c.execute("""CREATE VIEW prices_out AS SELECT p.security_id,p.ticker,p.trade_date,
p.open/coalesce(s.divisor,1.0) AS split_adjusted_open,
p.close/coalesce(s.divisor,1.0) AS split_adjusted_close
FROM p ASOF LEFT JOIN ladder s ON p.security_id=s.security_id AND p.trade_date<s.effective_date""")
assertok("SELECT abs((SELECT count(*) FROM p)-(SELECT count(*) FROM prices_out))")
counts={}
for year,number in c.execute("SELECT year(trade_date),count(*) FROM prices_out GROUP BY 1 ORDER BY 1").fetchall():
 dest=out/f'grading_prices_{year}.csv';tmp=dest.with_suffix('.csv.part')
 if dest.exists(): raise FileExistsError(dest)
 c.execute(f"COPY (SELECT * FROM prices_out WHERE year(trade_date)={year} ORDER BY trade_date,ticker) TO {path(tmp)} (FORMAT CSV, HEADER TRUE)")
 tmp.replace(dest);counts[year]=number
(out/'Grading_Price_Validation.json').write_text(json.dumps({'adjustment':'split_only','mode':a.mode,'through':a.asof,'rows_by_calendar_year':counts,
 'split_events':c.execute('SELECT count(*) FROM ladder').fetchone()[0]},indent=2)+'\n')
