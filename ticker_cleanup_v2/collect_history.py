import argparse,csv,sys,datetime as dt,subprocess,pathlib,glob,bisect,gzip,json,hashlib,urllib.request,concurrent.futures as cf,time,os,collections
import pyarrow.parquet as pq
R=pathlib.Path(__file__).parent;parser=argparse.ArgumentParser();parser.add_argument('--repo',default=str(R/'us_symbols_history'));parser.add_argument('--history-dir',default=str(R/'history'));parser.add_argument('--input-glob',default='inputs/*.parquet');parser.add_argument('--dates-json');parser.add_argument('--workers',type=int,default=6);args=parser.parse_args();E=pathlib.Path(args.history_dir);E.mkdir(exist_ok=True);(E/'days').mkdir(exist_ok=True);(E/'names').mkdir(exist_ok=True)
def safe_write(p,obj):
 tmp=p.with_suffix(p.suffix+'.tmp');
 with gzip.open(tmp,'wt',encoding='utf8',compresslevel=5) as f:json.dump(obj,f,separators=(',',':'))
 tmp.replace(p)
def get(url):
 for i in range(4):
  try:
   with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'Backtest research historical listing validation'}),timeout=25) as f:b=f.read()
   return b,hashlib.sha256(b).hexdigest()
  except Exception as ex:
   if i==3:raise
   time.sleep(2**i)
repo=pathlib.Path(args.repo);logs=subprocess.check_output(['git','-C',str(repo),'log','--format=%ct %H'],text=True).splitlines();commits=sorted((int(x.split()[0]),x.split()[1]) for x in logs);stamps=[x[0] for x in commits]
def commit(d):
 t=int(dt.datetime.combine(dt.date.fromisoformat(d),dt.time.max,tzinfo=dt.timezone.utc).timestamp());i=bisect.bisect_right(stamps,t)-1;return commits[i] if i>=0 else (None,None)
dates=set()
if args.dates_json: dates=set(json.load(open(args.dates_json)))
else:
 for p in glob.glob(args.input_glob):
  for b in pq.ParquetFile(p).iter_batches(columns=['trade_date'],batch_size=100000):dates.update(str(x)[:10] for x in b.column(0).to_pylist() if x)
dates=sorted(dates);assert dates;(E/'dates.json').write_text(json.dumps(dates))
def finra(d,prefix):
 u=f'https://cdn.finra.org/equity/regsho/daily/{prefix}shvol{d.replace("-","")}.txt';b,h=get(u);reader=csv.DictReader(b.decode().splitlines(),delimiter='|');records=[r for r in reader if r.get('Date')==d.replace('-','') and r.get('Symbol')];assert len(records)>100,(d,prefix,len(records));return sorted({r['Symbol'].strip().upper() for r in records}),h
# Each daily worker downloads source data only, writes compact symbol membership and hashes. No user records sent.
def day(d):
 p=E/'days'/f'{d}.json.gz';
 if p.exists():
  try:
   with gzip.open(p,'rt') as f: old=json.load(f)
   if not old.get('errors'): return 'existing',d
  except Exception:pass
 result={'date':d,'errors':{}}
 for prefix,key in [('FORF','OTC'),('CNMS','NMS')]:
  try:result[key],result[key+'_sha']=finra(d,prefix)
  except Exception as ex:result['errors'][key]=str(ex)[:180]
 ts,h=commit(d);result['commit']=h;result['snapshot_time']=ts
 if h:
  try:
   b,sha=get(f'https://raw.githubusercontent.com/rreichel3/US-Stock-Symbols/{h}/all/all_tickers.txt');z=[x.strip().upper() for x in b.decode().splitlines() if x.strip()];assert len(z)>1000;result['listed']=sorted(set(z));result['listed_sha']=sha
  except Exception as ex:result['errors']['listed']=str(ex)[:180]
 safe_write(p,result);return 'partial' if result['errors'] else 'ok',d
# Full security names on first and last trading days each month, exact commit references; additional dates on demand for ticker reuse/changes.
months=collections.defaultdict(list)
for d in dates:months[d[:7]].append(d)
name_jobs=[]
for m,ds in months.items():
 for d in {ds[0],ds[-1]}:
  ts,h=commit(d)
  if h:name_jobs.append((d,h,ts))
def names(job):
 d,h,ts=job;p=E/'names'/f'{d}.json.gz';
 if p.exists():
  try:
   with gzip.open(p,'rt') as f: old=json.load(f)
   if not old.get('errors'): return 'existing',d
  except Exception:pass
 out={'date':d,'commit':h,'snapshot_time':ts,'names':[],'hashes':{},'errors':{}}
 for e in ['amex','nasdaq','nyse']:
  try:
   b,sha=get(f'https://raw.githubusercontent.com/rreichel3/US-Stock-Symbols/{h}/{e}/{e}_full_tickers.json');a=json.loads(b);assert len(a)>50;out['hashes'][e]=sha;out['names'] += [[x['symbol'],x['name'],x.get('country'),e] for x in a]
  except Exception as ex:out['errors'][e]=str(ex)[:180]
 safe_write(p,out);return 'partial' if out['errors'] else 'ok',d
# Start dated sources concurrently, 6 lanes, durable per-date checkpoint; dispatch new immediately.
counts=collections.Counter()
with cf.ThreadPoolExecutor(max_workers=args.workers) as pool:
 fs=[]
 for m,ds in sorted(months.items()):
  fs.extend(pool.submit(names,j) for j in name_jobs if j[0][:7]==m)
  fs.extend(pool.submit(day,d) for d in ds)
 for i,f in enumerate(cf.as_completed(fs),1):
  try:kind,d=f.result();counts[kind]+=1
  except Exception as ex:counts['failed']+=1;print('failed',str(ex)[:180],flush=True)
  if i%20==0:print('completed',i,'/',len(fs),dict(counts),flush=True)
(E/'collection_summary.json').write_text(json.dumps({'dates':len(dates),'name_snapshots':len(name_jobs),'results':counts},indent=2));print('DONE',counts,flush=True)
