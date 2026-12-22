"""Process original month in parallel. Produces validated native outputs and exact recovery archive."""
import argparse,subprocess,sys,pathlib,csv,json,collections,concurrent.futures as cf,hashlib,zipfile,shutil
p=argparse.ArgumentParser();p.add_argument('--month-dir',required=True);p.add_argument('--workers',type=int,default=4);a=p.parse_args();R=pathlib.Path(__file__).parent;D=pathlib.Path(a.month_dir);M=D/'map';O=D/'output';O.mkdir(exist_ok=True);recs={r['name']:r for r in map(json.loads,(D/'input_receipts.jsonl').read_text().splitlines())};assert set(recs)=={p.name for p in (D/'input').iterdir()}
def h(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def run(args):
 p=subprocess.run([sys.executable,*map(str,args)],capture_output=True,text=True);assert not p.returncode,p.stderr[-4000:];return p.stdout
def job(item):
 name,rec=item;src=D/'input'/name;assert h(src)==rec['sha'];p=O/name;p.mkdir(exist_ok=True);ext=src.suffix
 keep=p/('kept'+ext);removed=p/('removed'+ext);mask=p/'mask.gz';receipt=p/'receipt.json';index=p/'removed_index.csv.gz';ab=p/'abcd';ab.mkdir(exist_ok=True)
 if ext=='.csv' and src.open('rb').read(2)==b'\x1f\x8b':
  src=D/'input'/name;copy=p/(name+'.gz');shutil.copyfile(src,copy);src=copy;keep=p/'kept.csv.gz';removed=p/'removed.csv.gz'
 if not receipt.exists():
  run([R/'exact_filter.py','split','--input',src,'--keep',keep,'--removed',removed,'--mask',mask,'--receipt',receipt,'--decisions',M/'decisions.sqlite','--ticker-col','ticker','--date-col','trade_date','--recovery-index',index])
 r=json.loads(receipt.read_text());assert r['status']=='validated' and r['input_rows']==rec['rows'];assert h(keep)==r['keep']['sha256'] and h(removed)==r['removed']['sha256'];
 if not name.startswith('full_'):
  dest=p/'abcd_receipt.json'
  if not dest.exists():
   s=run([R/'split_filtered_abcd.py','--input',keep,'--out',ab,'--name',name.split('_',1)[1]]);dest.write_text(s)
  split=json.loads(dest.read_text());assert sum(s['rows'] for s in split['groups'].values())==r['kept_rows']
 else:split=None
 print(name, 'validated',r['input_rows'],r['kept_rows'],r['excluded_rows'],r['residual_rows'],flush=True)
 return {'input':rec,'receipt':r,'keep_path':str(keep.resolve()),'name':name,'split':split,'split_path':str(ab.resolve())}
with cf.ThreadPoolExecutor(max_workers=a.workers) as pool:result=list(pool.map(job,recs.items()))
sums=collections.defaultdict(collections.Counter)
for r in result:
 e=r['name'].split('_',1)[0]
 for k in ['input_rows','kept_rows','excluded_rows','residual_rows']:sums[e][k]+=r['receipt'][k]
assert sums['full']==sums['csv']==sums['lite'],sums
manifest={'files':result,'counts':{k:dict(v) for k,v in sums.items()},'status':'validated'};(D/'month_receipt.json').write_text(json.dumps(manifest,indent=2));
with zipfile.ZipFile(D/'recovery.zip','w',compression=zipfile.ZIP_DEFLATED,compresslevel=5) as z:
 for p in M.iterdir():
  if p.is_file():z.write(p,str(p.relative_to(D)))
 z.write(D/'input_receipts.jsonl','input_receipts.jsonl');z.write(D/'month_receipt.json','month_receipt.json')
 for r in result:
  d=O/r['name']
  for p in d.iterdir():
   if p.is_file() and p.name.startswith(('removed','mask','receipt','abcd_receipt')):z.write(p,str(p.relative_to(D)))
print('MONTH',D.name,dict(sums['full']),'recovery bytes',(D/'recovery.zip').stat().st_size,flush=True)
