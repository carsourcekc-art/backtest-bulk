import argparse, calendar, datetime as dt, hashlib, json, subprocess, sys, time, tempfile, os
from pathlib import Path
import duckdb
p=argparse.ArgumentParser();p.add_argument('index',type=Path);p.add_argument('parts',type=Path);p.add_argument('out',type=Path);p.add_argument('--once',action='store_true');a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
idx=json.loads(a.index.read_text());month={}
for x in idx['partitions']:
 k=x['partition'][-7:];month.setdefault(k,[]).append(x)
files={k:[a.parts/(x['partition']+'.parquet') for x in vv] for k,vv in month.items()}
def sha(path):
 with path.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def lo(k):return dt.date.fromisoformat(k.replace('_','-')+'-01')
def hi(k):return lo(k).replace(day=calendar.monthrange(lo(k).year,lo(k).month)[1])
def complete(k):return all(f.exists() and f.with_suffix('.json').exists() for f in files[k])
while True:
 pending=[k for k in sorted(month) if not(a.out/(k+'.json')).exists()]
 if not pending:break
 newly=[k for k in pending if complete(k)]
 if newly:
  pool_dir=a.out/'_work'
  with tempfile.TemporaryDirectory(prefix='structured-pins-',dir=a.out) as t:
   pp=Path(t)
   for kk in month:
    for f in files[kk]:
     rec=f.with_suffix('.json')
     if f.exists() and rec.exists():
      try:
       (pp/rec.name).write_bytes(rec.read_bytes())
       os.link(f,pp/f.name)
      except FileNotFoundError:
       (pp/rec.name).unlink(missing_ok=True)
   rc=subprocess.run([sys.executable,str(Path(__file__).with_name('build.py')),str(a.index),str(pp),str(pool_dir)]).returncode
  if rc:
   print('Projection conversion changed during read; rechecking pins and retrying',flush=True);time.sleep(6);continue
  pinned=json.loads((pool_dir/'structured_audit.json').read_text()); pool=pool_dir/'structured.parquet'
  c=duckdb.connect(config={'threads':'1','memory_limit':'400MB','temp_directory':str(a.out/'spill')})
  p=c.read_parquet(str(pool));p.create_view('events')
  for k in newly:
   safe=[]
   for f in files[k]:
    tmp_link=a.out/('_read_'+f.name);tmp_link.unlink(missing_ok=True);os.link(f,tmp_link);safe.append(str(tmp_link))
   c.read_parquet(safe,union_by_name=True).create_view('stocks',replace=True)
   dest=a.out/(k+'.parquet'); tmp=dest.with_suffix('.tmp')
   c.execute("""COPY (
SELECT s.ticker,s.trade_date::date trade_date,
to_json(list(struct_pack(date:=e.public_on,category:=e.kind,headline:=e.title) ORDER BY e.public_on DESC,e.kind,e.event_key))::VARCHAR structured_events,count(*)::BIGINT structured_count
FROM stocks s JOIN events e ON s.ticker=e.ticker AND e.eligible_on=s.trade_date
GROUP BY s.ticker,s.trade_date ORDER BY s.trade_date,s.ticker) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)""",[str(tmp)])
   c.read_parquet(str(tmp)).create_view('checks',replace=True)
   stats=c.execute('SELECT count(*),count(distinct(ticker,trade_date)),coalesce(sum(structured_count),0) FROM checks').fetchall()[0]; assert stats[0]==stats[1]
   tmp.replace(dest)
   receipt={'month':k,'status':'PASS','matched_stock_dates':stats[0],'stock_date_catalyst_entries':stats[2],'sha256':sha(dest),'pool_hash':pinned['output_sha256'],'window':'Exact first eligible trading session only; events do not repeat. Target-month projections complete. Final harmonized event pool can be reconciled after remaining projections arrive. Null after left join remains unknown.'}
   peer=dest.with_suffix('.json.tmp');peer.write_text(json.dumps(receipt)+'\n');peer.replace(dest.with_suffix('.json')); [Path(x).unlink() for x in safe]; print(json.dumps(receipt),flush=True)
  c.close()
 if a.once:break
 time.sleep(15)
