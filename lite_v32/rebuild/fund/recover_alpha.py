"""Recover same period already-public AlphaDojo numeric fields dropped by older CASE order."""
import argparse,glob,hashlib,json,re
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import duckdb
def sha(path):
 with open(path,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def q(x):return "'"+str(x).replace("'","''")+"'"
KEYS={'revenue':'total_operating_revenue','gross_profit':'gross_profit_amount','eps_basic':'eps_basic','eps_diluted':'eps_diluted'}
def work(k,ps,out):
 z=out/(k+'.parquet')
 rc=z.with_suffix('.json')
 fingerprint=hashlib.sha256((sha(__file__)+'\n'+'\n'.join(sha(x) for x in ps)).encode()).hexdigest()
 if z.exists() and rc.exists():
  r=json.loads(rc.read_text())
  if r['signature']==fingerprint and r['sha256']==sha(z):return r
 with duckdb.connect(config={'threads':1,'memory_limit':'200MB','preserve_insertion_order':False}) as c:
  c.read_parquet(ps,union_by_name=True).create_view('m')
  cols={x[0] for x in c.execute('DESCRIBE m').fetchall()}
  raw=lambda n:n if n in cols else 'NULL'
  n=lambda x:f'try_cast({raw(x)} AS DOUBLE)'
  d=lambda x:f'try_cast({raw(x)} AS DATE)'
  period=d('syncster_quarter_period_end'); pub=d('syncster_quarter_filed')
  ap=d('alphadojo_quarter_report_period_end');ad=d('alphadojo_quarter_public_on')
  gate=f"{period}={ap} AND {pub}<trade_date AND {ad}<trade_date AND {ap}<trade_date AND {ad}>={ap} AND upper({raw('alphadojo_quarter_currency')}) IN ('USD','US DOLLAR','US DOLLARS')"
  selects=[]
  for dest,source in KEYS.items():
   old=n('syncster_quarter_'+dest);new=n('alphadojo_quarter_'+source)
   selects.append(f'CASE WHEN {gate} AND {old} IS NULL AND isfinite({new}) THEN {new} END AS quarter_{dest}')
  c.execute(f'CREATE TEMP TABLE result AS SELECT ticker,trade_date::date trade_date,{",".join(selects)} FROM m')
  nums=c.execute('SELECT count(*),count(distinct(ticker,trade_date)),'+','.join(f'count(quarter_{x})' for x in KEYS)+' FROM result').fetchone()
  assert nums[0]==nums[1] and nums[0]>0,(k,nums)
  t=z.with_suffix('.tmp');c.execute(f'COPY (SELECT * FROM result ORDER BY trade_date,ticker) TO {q(t)} (FORMAT PARQUET,COMPRESSION ZSTD)');t.replace(z)
  r=dict(month=k,rows=nums[0],signature=fingerprint,sha256=sha(z),counts=dict(zip(['quarter_'+x for x in KEYS],nums[2:])))
  t=rc.with_suffix('.tmp');t.write_text(json.dumps(r,indent=2)+'\n');t.replace(rc)
  return r
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--parts',required=True);p.add_argument('--out',type=Path,required=True);p.add_argument('--month');p.add_argument('--workers',type=int,default=2);a=p.parse_args()
 a.out.mkdir(parents=True,exist_ok=True)
 jobs={}
 for f in sorted(glob.glob(a.parts)):
  mt=re.fullmatch(r'Year[1-6]_(\d{4}_\d{2})\.parquet',Path(f).name)
  if mt and (not a.month or a.month==mt[1]):jobs.setdefault(mt[1],[]).append(f)
 assert jobs
 rs=[]
 with ThreadPoolExecutor(max_workers=a.workers) as e:
  for x in e.map(lambda k:work(k,jobs[k],a.out),sorted(jobs)):
   rs.append(x);print(x['month'],x['rows'],x['counts'],flush=True)
 su={k:sum(r['counts'][k] for r in rs) for k in rs[0]['counts']}
 mi={'rows':sum(r['rows'] for r in rs),'months':len(rs),'counts':su}
 print(mi,flush=True)
 z=a.out/('sample_'+a.month+'.json' if a.month else 'audit.json');z.write_text(json.dumps(mi,indent=2)+'\n')
if __name__=='__main__':main()
