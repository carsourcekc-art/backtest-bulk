"""Recover short counts/cover ratios omitted by a narrow projection, plus filed insider net."""
import argparse, glob, hashlib, json, re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import duckdb
q=lambda x:"'"+str(x).replace("'","''")+"'"
def read(ps):return 'read_parquet(['+','.join(map(q,ps))+'],union_by_name=true)'
def sha(path):
 with path.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def run(task):
 mo,master,prior,ins,out=task; dest=out/(mo+'.parquet');j=dest.with_suffix('.json')
 signature=hashlib.sha256(Path(__file__).read_bytes())
 for f in master+prior+ins:
  p=Path(f); s=p.stat(); signature.update(f'{p.name}\n{s.st_size}\n{s.st_mtime_ns}\n'.encode())
 sig=signature.hexdigest()
 if dest.exists() and j.exists():
  r=json.loads(j.read_text())
  if r.get('signature')==sig and r.get('sha256')==sha(dest):return r
 months=[str(p.stem).split('_')[0] for p in map(Path,master)]
 c=duckdb.connect(config={'threads':1,'memory_limit':'280MB','preserve_insertion_order':False})
 c.execute(f"""CREATE TEMP VIEW s AS SELECT ticker,trade_date::date trade_date,release_partition,
   try_cast(short_interest_available_date AS DATE) latest_pub,try_cast(short_interest_age_days AS DOUBLE) latest_age,
   try_cast(short_interest_pct_shares_outstanding AS DOUBLE) latest_pct
   FROM {read(master)};
   CREATE TEMP VIEW o AS SELECT ticker,trade_date::date trade_date,release_partition,
   try_cast(short_interest_available_date AS DATE) orig_pub,
   try_cast(short_interest_settlement_date AS DATE) orig_settle,
   try_cast(short_interest_age_days AS DOUBLE) orig_age,try_cast(short_shares AS DOUBLE) short_shares,
   try_cast(days_to_cover AS DOUBLE) days_to_cover,
   try_cast(short_interest_pct_shares_outstanding AS DOUBLE) orig_pct
   FROM {read(prior)};
   CREATE TEMP VIEW i AS SELECT * FROM {read(ins)}
   WHERE date_trunc('month',trade_date)::date=DATE {q(mo.replace('_','-')+'-01')}
   QUALIFY count(*) OVER(PARTITION BY ticker,trade_date)=1;
   CREATE TEMP VIEW matches AS
   SELECT s.*,o.* EXCLUDE(ticker,trade_date,release_partition),
   orig_settle<orig_pub AND orig_pub<trade_date AND orig_age=date_diff('day',orig_settle,trade_date)
        AND (latest_pub=orig_pub AND latest_age=orig_age) same_observation,
   CASE WHEN coalesce(sec_insider_purchases,0)+coalesce(sec_insider_sales,0)>0
    AND (coalesce(sec_insider_purchases,0)=0 OR (sec_insider_purchases=1 AND sec_insider_purchase_reported_shares IS NOT NULL))
    AND (coalesce(sec_insider_sales,0)=0 OR (sec_insider_sales=1 AND sec_insider_sale_reported_shares IS NOT NULL))
    THEN coalesce(sec_insider_purchase_reported_shares,0)-coalesce(sec_insider_sale_reported_shares,0) END net_reported_insider_shares,
   CASE WHEN coalesce(sec_insider_purchases,0)+coalesce(sec_insider_sales,0)>0
    AND (coalesce(sec_insider_purchases,0)=0 OR (sec_insider_purchase_known_value IS NOT NULL AND sec_insider_purchases_without_value=0))
    AND (coalesce(sec_insider_sales,0)=0 OR (sec_insider_sale_known_value IS NOT NULL AND sec_insider_sales_without_value=0))
    THEN coalesce(sec_insider_purchase_known_value,0)-coalesce(sec_insider_sale_known_value,0) END net_reported_insider_value_usd
   FROM s JOIN o USING(ticker,trade_date,release_partition)
   LEFT JOIN i USING(ticker,trade_date);
   CREATE TEMP VIEW overlay AS SELECT ticker,trade_date,
   CASE WHEN same_observation AND short_shares>=0 AND isfinite(short_shares) THEN short_shares END short_interest_shares,
   CASE WHEN same_observation AND short_shares>=0 AND isfinite(short_shares) AND days_to_cover>=0 AND isfinite(days_to_cover)
     THEN days_to_cover END short_interest_days_to_cover,
   net_reported_insider_shares,net_reported_insider_value_usd
   FROM matches;""")
 srows=c.execute("SELECT count(*),count(distinct(ticker,trade_date)) FROM s").fetchone()
 origrows=c.execute("SELECT count(*),count(distinct(ticker,trade_date)) FROM o").fetchone()
 keyrows=c.execute("SELECT count(*),count(distinct(ticker,trade_date)) FROM matches").fetchone()
 assert srows==origrows==keyrows and srows[0]==srows[1] and srows[0]>0,(mo,srows,origrows,keyrows)
 a=c.execute("""SELECT count(*) FILTER(WHERE latest_age IS NOT NULL) age,
     count(*) FILTER(WHERE latest_pct IS NOT NULL) pct,
     count(*) FILTER(WHERE latest_age IS NOT NULL AND latest_pct IS NULL) age_without_pct,
     count(*) FILTER(WHERE latest_age IS NOT NULL AND same_observation AND short_shares IS NOT NULL) verified_shares_with_age,
     count(*) FILTER(WHERE latest_age IS NOT NULL AND same_observation AND short_shares IS NOT NULL AND latest_pct IS NULL) verified_shares_with_age_without_pct,
     count(*) FILTER(WHERE orig_pub IS NOT NULL AND orig_settle>=orig_pub OR orig_pub>=trade_date) excluded_late_observations
     FROM matches""").fetchone()
 b=c.execute("""SELECT count(short_interest_shares),count(short_interest_days_to_cover),
     count(net_reported_insider_shares),count(net_reported_insider_value_usd) FROM overlay""").fetchone()
 tmp=dest.with_suffix('.tmp')
 c.execute(f"COPY (SELECT * FROM overlay ORDER BY trade_date,ticker) TO {q(tmp)} (FORMAT PARQUET,COMPRESSION ZSTD)")
 tmp.replace(dest)
 r=dict(signature=sig,month=mo,rows=srows[0],sha256=sha(dest),
     diagnosis=dict(zip(['age_populated','pct_populated','age_without_pct','verified_shares_with_age','verified_shares_with_age_without_pct','excluded_late_observations'],a)),
     populated=dict(zip(['short_interest_shares','short_interest_days_to_cover','net_reported_insider_shares','net_reported_insider_value_usd'],b)),
     source="Previously integrated report shares and cover, authenticated by exact stock date and same settlement-age and first publication as current V32. Separately published SEC Form 4 issuer-date transaction overlay.")
 tmpj=j.with_suffix('.tmp');tmpj.write_text(json.dumps(r,indent=2)+'\n');tmpj.replace(j)
 return r
def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--current',required=True);p.add_argument('--prior-full',required=True)
 p.add_argument('--insider',required=True);p.add_argument('--out',type=Path,required=True)
 p.add_argument('--workers',type=int,default=3);p.add_argument('--month')
 a=p.parse_args()
 a.out.mkdir(parents=True,exist_ok=True)
 def group(pattern):
  ans={}
  for f in sorted(glob.glob(pattern)):
   match=re.match(r'Year[1-6]_(\d{4}_\d{2})',Path(f).name)
   if match and (not a.month or match[1]==a.month):ans.setdefault(match[1],[]).append(f)
  return ans
 current=group(a.current); prior=group(a.prior_full); ins=glob.glob(a.insider)
 assert current and set(current)==set(prior) and ins,(len(current),len(prior),len(ins))
 tasks=[(mo,c,prior[mo],ins,a.out) for mo,c in sorted(current.items())]
 rs=[]
 with ThreadPoolExecutor(max_workers=a.workers) as pool:
  for r in pool.map(run,tasks):
   rs.append(r);print(r['month'],r['rows'],r['populated'],flush=True)
 stats=dict(months=len(rs),rows=sum(r['rows'] for r in rs))
 for section in ('diagnosis','populated'):
  stats[section]={k:sum(r[section][k] for r in rs) for k in rs[0][section]}
 print(json.dumps(stats),flush=True)
 dest=a.out/('sample_'+a.month+'.json' if a.month else 'audit.json')
 dest.write_text(json.dumps(stats,indent=2)+'\n')
if __name__=='__main__':main()
