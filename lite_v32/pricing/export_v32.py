"""Project published V32 price rows into annual split-only grading CSVs, no split reapplication."""
import argparse, json, hashlib, pathlib, duckdb, time
p=argparse.ArgumentParser()
for key in ('index','parts','out'):p.add_argument('--'+key,required=True)
p.add_argument('--wait',type=int,default=0);p.add_argument('--index-sha')
a=p.parse_args()
b=pathlib.Path(a.index).read_bytes()
index_sha=hashlib.sha256(b).hexdigest()
if a.index_sha and index_sha!=a.index_sha:raise ValueError('Index checksum mismatch')
idx=json.loads(b); assert idx['canonical_release']=='V32' and len(idx['partitions'])==78
parts=pathlib.Path(a.parts); out=pathlib.Path(a.out);out.mkdir(parents=True,exist_ok=True)
dl=time.monotonic()+a.wait
files=[]
for item in idx['partitions']:
 pid=item['partition'];f=parts/(pid+'.parquet');r=parts/(pid+'.json')
 while not (f.is_file() and r.is_file()):
  if time.monotonic()>dl:raise TimeoutError(pid)
  time.sleep(3)
 j=json.loads(r.read_bytes())
 assert j['partition']==pid and j['rows']==item['rows'] and j['source_sha']==item['sha256']
 with f.open('rb') as binary: assert hashlib.file_digest(binary,'sha256').hexdigest()==j['sha256']
 files.append(str(f))
print('All 78 input pins verified',flush=True)
spill=out/'spill';spill.mkdir(exist_ok=True)
c=duckdb.connect(config={'threads':2,'memory_limit':'850MB','temp_directory':str(spill)})
c.read_parquet(files,union_by_name=True).create_view('src')
c.execute("""CREATE TEMP TABLE px AS SELECT ticker,trade_date,open,close,price_basis,
nullif(trim(isin),'') AS source_isin,sec_cik AS source_sec_cik FROM src""")
assert c.execute('SELECT count(*),count(distinct(ticker,trade_date)),count(*) FILTER(WHERE ticker IS NULL OR trade_date IS NULL) FROM px').fetchone()==(idx['daily_rows'],idx['daily_rows'],0)
q=lambda x:"'"+str(x).replace("'","''")+"'"
c.execute("""CREATE TEMP VIEW adjudicated AS SELECT *, CASE
WHEN price_basis IS DISTINCT FROM 'split_adjusted' THEN 'basis_not_verified_split_only'
WHEN close IS NULL THEN 'closing_quote_missing'
WHEN NOT isfinite(close) OR close<=0 THEN 'invalid_closing_quote'
ELSE 'included' END AS decision FROM px""")
col='trade_date AS "Date",ticker AS "Ticker",close AS "Split adjusted closing price"'
files_out=[]
for y,n in c.execute("SELECT year(trade_date),count(*) FROM adjudicated WHERE decision='included' GROUP BY 1 ORDER BY 1").fetchall():
 f=out/f'grading_prices_{y}.csv';tmp=f.with_suffix('.csv.part')
 c.execute(f"COPY (SELECT {col} FROM adjudicated WHERE decision='included' AND year(trade_date)={y} ORDER BY trade_date,ticker) TO {q(tmp)} (FORMAT CSV,HEADER true)")
 assert c.execute("SELECT count(*) FROM read_csv(?,header=true,all_varchar=true)",[str(tmp)]).fetchone()[0]==n
 assert tmp.open().readline().strip()=='Date,Ticker,Split adjusted closing price'
 tmp.replace(f)
 with f.open('rb') as h: files_out.append({'year':y,'rows':n,'bytes':f.stat().st_size,'file':f.name,'sha256':hashlib.file_digest(h,'sha256').hexdigest()})
 print(y,n,flush=True)
f=out/'grading_excluded_basis_and_identity.csv'
c.execute(f"COPY (SELECT ticker,trade_date,price_basis,source_isin,source_sec_cik,decision FROM adjudicated WHERE decision!='included' ORDER BY trade_date,ticker) TO {q(f)} (FORMAT CSV,HEADER true)")
by_basis=c.execute("""SELECT year(trade_date) y,price_basis,decision,count(*) n,count(open),count(close),count(source_isin),count(source_sec_cik) FROM adjudicated GROUP BY ALL ORDER BY 1,2,3""").fetchall()
summary={'release':'V32','index_sha256':index_sha,'input_partitions':len(files),'input_rows':idx['daily_rows'],'files':files_out,'breakdown_columns':['year','basis','decision','rows','opens','closes','source_isin','source_sec_cik'],'breakdown':by_basis,'source_isin_semantics':'Dated row source value only; not certified an invariant share-class key. Never stitch ambiguous ticker histories.','price_semantics':'Original split_adjusted-labeled values copied without adjustment; known ex-post and only valid for grading, not nominal-price features.'}
(out/'Grading_Price_Validation.json').write_text(json.dumps(summary,indent=2)+'\n');print('PASS',flush=True)
