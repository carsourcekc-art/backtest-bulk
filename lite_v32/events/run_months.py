"""Build checksummed sparse Lite event joins for every V32 monthly projection as it becomes ready."""
import argparse,json,time
from pathlib import Path
import duckdb
from prepare import sha,q
def main():
 p=argparse.ArgumentParser()
 for k in ('parts','index','events','out','baseline'):p.add_argument('--'+k,type=Path,required=True)
 a=p.parse_args();a.out.mkdir(exist_ok=True,parents=True)
 idx=json.loads(a.index.read_text()); assert idx['canonical_release']=='V32'
 wanted={r['partition']:r for r in idx['partitions']};assert len(wanted)==78
 batches=(Path(__file__).parent/'daily_batch.sql').read_text()
 c=duckdb.connect(config=dict(threads=1,memory_limit='500MB',temp_directory=str(a.out/'spill'),max_temp_directory_size='400MB'))
 bp=a.baseline.resolve()
 inputs=[x for x in json.loads((bp/'input_pins.json').read_text())['files'] if x['path'].split('/')[0] in ('baseline','replacements')]
 assert len(inputs)==78
 physical=[bp/x['path'] for x in inputs]
 assert all(p.stat().st_size==x['bytes'] and sha(p)==x['sha256'] for p,x in zip(physical,inputs))
 c.execute(f"CREATE TEMP TABLE lite_market_sessions AS SELECT DISTINCT trade_date::DATE trade_date FROM read_parquet([{','.join(map(q,physical))}],union_by_name=true)")
 assert c.execute('SELECT count(*) FROM lite_market_sessions').fetchone()[0]>1450
 deadline=time.monotonic()+14400
 coverage=a.events/'Event_Coverage.json'
 while not coverage.exists():
  if time.monotonic()>deadline:raise TimeoutError('Missing complete event pool receipt')
  time.sleep(3)
 event_receipt=json.loads(coverage.read_text())
 shards=sorted((a.events/'pool').glob('*.parquet'));assert len(shards)==32
 assert {v.name:sha(v) for v in shards}==event_receipt['out_sha256']
 bymonth={}
 for key in wanted:bymonth.setdefault(key.split('_',1)[1],[]).append(key)
 assert len(bymonth)==73
 waiting=set(bymonth)
 while waiting:
  for month in sorted(waiting):
   month_keys=bymonth[month];r=a.out/(month+'.json'); result=a.out/(month+'.parquet')
   if r.exists():
    x=json.loads(r.read_text());assert x['event_pool_sha']==sha(coverage) and x['sha256']==sha(result)
    waiting.remove(month);continue
   sources=[a.parts/(key+'.parquet') for key in month_keys]
   if not all(x.exists() and x.with_suffix('.json').exists() for x in sources):continue
   spine_rows=0; consistent=True
   for source,key in zip(sources,month_keys):
    for attempt in range(6):
     try:
      x=json.loads(source.with_suffix('.json').read_text())
      if x['source_sha']==wanted[key]['sha256'] and x['sha256']==sha(source) and x['rows']==wanted[key]['rows']:break
     except (OSError,ValueError): pass
     time.sleep(0.5)
    else:
     consistent=False;break
    spine_rows+=x['rows']
   if not consistent:continue
   c.execute(f"CREATE OR REPLACE TEMP TABLE keys AS SELECT ticker,trade_date::DATE trade_date,hash(ticker)%32 bucket FROM read_parquet([{','.join(map(q,sources))}],union_by_name=true)")
   assert c.execute('SELECT count(*),count(DISTINCT(ticker,trade_date)) FROM keys').fetchone()==(spine_rows,spine_rows)
   first,last=c.execute("SELECT min(trade_date),max(trade_date) FROM lite_market_sessions WHERE strftime(trade_date,'%Y_%m')=?",[month]).fetchone()
   prior=c.execute("SELECT max(trade_date) FROM lite_market_sessions WHERE trade_date<?",[first]).fetchone()[0]
   bounds=f"eligible_on<=DATE {q(last)}" + (f" AND eligible_on>DATE {q(prior)}" if prior else "")
   c.execute('DROP TABLE IF EXISTS monthly')
   absent=allocated=0
   for f in shards:
    b=int(f.stem.split('=')[1])
    c.execute(f'CREATE OR REPLACE TEMP VIEW lite_stock_dates AS SELECT ticker,trade_date FROM keys WHERE bucket={b}')
    c.execute(f'CREATE OR REPLACE TEMP VIEW lite_event_pool AS SELECT * FROM read_parquet({q(f)}) WHERE {bounds}')
    c.execute(batches)
    n,un=c.execute(f'''SELECT count(*),count(*) FILTER(WHERE k.ticker IS NULL) FROM lite_event_allocation e
      LEFT JOIN lite_stock_dates k ON e.ticker=k.ticker AND e.first_session=k.trade_date
      WHERE strftime(e.first_session,'%Y_%m')={q(month)}''').fetchone()
    allocated+=n;absent+=un
    c.execute(('CREATE TEMP TABLE monthly AS ' if b==0 else 'INSERT INTO monthly ')+'SELECT * FROM lite_daily_events')
   rows,u,maj,ordinary,dropped,bad=c.execute("SELECT count(*),count(DISTINCT(ticker,trade_date)),sum(major_count),sum(ordinary_count),sum(dropped_count),count(*) FILTER(WHERE ordinary_count>20 OR json_array_length(events)<>major_count+ordinary_count OR regexp_matches(lower(events),'https?://|www\\.')) FROM monthly").fetchone()
   assert rows==u and not bad and (maj or 0)+(ordinary or 0)+(dropped or 0)==allocated-absent
   temp=a.out/(month+'.tmp')
   c.execute(f'COPY (SELECT * FROM monthly ORDER BY trade_date,ticker) TO {q(temp)} (FORMAT PARQUET,COMPRESSION ZSTD)')
   temp.replace(result)
   rt=r.with_suffix('.tmpjson');rt.write_text(json.dumps(dict(status='PASS',partitions=month_keys,spine_rows=spine_rows,event_stock_dates=rows,major=maj,ordinary=ordinary,dropped=dropped,first_session_allocations=allocated,missing_ticker_on_first_session=absent,sha256=sha(result),event_pool_sha=sha(coverage))))
   rt.replace(r);waiting.remove(month);print(month,rows,flush=True)
  if waiting:
   if time.monotonic()>deadline:raise TimeoutError(f'{len(waiting)} monthly source(s) not available')
   time.sleep(3)
if __name__=='__main__':main()
