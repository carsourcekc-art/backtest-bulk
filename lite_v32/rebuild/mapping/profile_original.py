"""Hash-pin and profile original source partitions with bounded Arrow batches."""
from pathlib import Path
import argparse, hashlib, json
import os
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from collections import Counter

FUND_DIR=Path(os.environ.get('LITE_FUND_SUPPLEMENT_DIR','/tmp/lite_rebuild/fund/omitted'))
EVENTS_DIR=Path(os.environ.get('LITE_EVENT_SUPPLEMENT_DIR','/tmp/lite_rebuild/events/full_event_fields'))
EVENT_TAGS='form_144 form144 ftc clinical zip8k delisting analyst sec_insider last_form_d reg_a rega fda_ sec_litigation sec_suspension sec_original_earnings 13d'.split()
FUND_FIELDS=set('ticker trade_date company quote_type short_shares short_interest_settlement_date short_interest_available_date days_to_cover avg_daily_volume short_interest_age_days short_interest_pct_shares_outstanding finra_fill_short_shares finra_fill_days_to_cover finra_settlement finra_published_on defeatbeta_sec_filed_on isin cik sec_cik exchange sector industry'.split())

def optional_projection(pf, pin, directory, should_keep):
 if not directory.exists(): return
 out=directory/(pin['partition']+'.parquet')
 if out.exists() and out.with_suffix('.json').exists():
  if json.loads(out.with_suffix('.json').read_text()).get('source_sha')==pin['sha256']: return
 cols=[x for x in pf.schema_arrow.names if should_keep(x)]
 tmp=out.with_suffix('.tmp')
 with pq.ParquetWriter(tmp,pa.schema([pf.schema_arrow.field(x) for x in cols]),compression='zstd') as w:
  for b in pf.iter_batches(columns=cols,batch_size=16384,use_threads=False):
   w.write_batch(b)
 tmp.replace(out)
 with out.open('rb') as f: sha=hashlib.file_digest(f,'sha256').hexdigest()
 tmp=out.with_suffix('.receipt-tmp')
 tmp.write_text(json.dumps({'columns':cols,'source_sha':pin['sha256'],'sha256':sha,'rows':pin['rows']}))
 tmp.replace(out.with_suffix('.json'))

def run(data, output, pin, projection_only=False):
 if output.exists() and (not FUND_DIR.exists() or (FUND_DIR/(pin['partition']+'.json')).exists()) and (not EVENTS_DIR.exists() or (EVENTS_DIR/(pin['partition']+'.json')).exists()) and not projection_only:
  old=json.loads(output.read_text())
  if old.get('sha256')==pin['sha256'] and old.get('profile_method')=='arrow_nonblank_v1':
   return old
 with data.open('rb') as f:
  if hashlib.file_digest(f,'sha256').hexdigest()!=pin['sha256']:raise ValueError('File checksum differs from pinned master')
 pf=pq.ParquetFile(data)
 fields=pf.schema_arrow.names
 if pf.metadata.num_rows!=pin['rows'] or len(fields)!=pin['fields']:raise ValueError('Row/field counts differ from pinned master')
 optional_projection(pf,pin,FUND_DIR,lambda x: x in FUND_FIELDS)
 optional_projection(pf,pin,EVENTS_DIR,lambda x: x in ('ticker','trade_date') or any(t in x for t in EVENT_TAGS))
 if projection_only:return {'partition':pin['partition'],'rows':pin['rows'],'populated':dict.fromkeys(fields)}
 fields_by_type={str(x.name):str(x.type) for x in pf.schema_arrow}
 nonnull=Counter(dict.fromkeys(fields,0)); populated=nonnull.copy()
 for batch in pf.iter_batches(batch_size=8192,use_threads=False):
  for name,arr in zip(fields,batch.columns):
   k=len(arr)-arr.null_count
   nonnull[name]+=k
   if not k:continue
   t=arr.type
   if pa.types.is_dictionary(t):arr=arr.dictionary_decode();t=arr.type
   if pa.types.is_string(t) or pa.types.is_large_string(t) or getattr(pa.types,'is_string_view',lambda _:False)(t):
    if getattr(pa.types,'is_string_view',lambda _:False)(t):arr=arr.cast(pa.string())
    arr=pc.utf8_trim_whitespace(arr)
    k=pc.sum(pc.cast(pc.not_equal(arr,''),pa.int64())).as_py()
   elif pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
    k=pc.sum(pc.cast(pc.greater(pc.list_value_length(arr),0),pa.int64())).as_py()
   elif pa.types.is_floating(t):
    k=pc.sum(pc.cast(pc.is_finite(arr),pa.int64())).as_py()
   populated[name]+=int(k or 0)
 short_audit={}
 if {'short_interest_age_days','short_interest_available_date','short_shares','finra_fill_short_shares','finra_published_on'}.issubset(fields):
  import duckdb
  db=duckdb.connect(config={'threads':1,'memory_limit':'180MB'})
  db.read_parquet(str(data)).create_view('p')
  q=db.execute('''SELECT 
   count(*) FILTER(WHERE age AND pub) age_with_public_report,
   count(*) FILTER(WHERE age AND pub AND shares IS NULL AND si_pct IS NULL) age_with_public_report_but_missing_both_values,
   count(*) FILTER(WHERE finpub AND finshares>=0 AND (shares IS NULL OR NOT pub)) finra_shares_available_new_candidate,
   count(*) FILTER(WHERE pub AND shares>=0) prior_eligible_share_values,
   count(*) FILTER(WHERE pub AND si_pct>=0) prior_eligible_pct_values
   FROM (SELECT TRY_CAST(short_interest_age_days AS DOUBLE)>=0 age,
    TRY_CAST(short_interest_available_date AS DATE)<TRY_CAST(trade_date AS DATE) pub,
    TRY_CAST(finra_published_on AS DATE)<TRY_CAST(trade_date AS DATE) finpub,
    TRY_CAST(short_shares AS DOUBLE) shares,
    TRY_CAST(short_interest_pct_shares_outstanding AS DOUBLE) si_pct,
    TRY_CAST(finra_fill_short_shares AS DOUBLE) finshares
    FROM p)''')
  short_audit=dict(zip((x[0] for x in q.description),q.fetchone()))
 result={'short_audit':short_audit,'partition':pin['partition'],'rows':pin['rows'],'sha256':pin['sha256'],'profile_method':'arrow_nonblank_v1','type':fields_by_type,'nonnull':nonnull,'populated':populated}
 p=output.with_suffix('.tmp');p.write_text(json.dumps(result,separators=(',',':')));p.replace(output)
 return result

if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--index',required=True,type=Path);p.add_argument('--data',required=True,type=Path);p.add_argument('--out',required=True,type=Path);p.add_argument('--partition',required=True);p.add_argument('--projection-only',action='store_true');a=p.parse_args()
 pin=next(x for x in json.loads(a.index.read_text())['partitions'] if x['partition']==a.partition)
 r=run(a.data,a.out,pin,a.projection_only)
 print(r['partition'],r['rows'],len(r['populated']))

