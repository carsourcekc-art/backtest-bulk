"""Append only verified official event facts to the corrected draft. Independent existing-value and historical key validation."""
import argparse,collections,datetime as dt,hashlib,json,pathlib
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
p=pathlib.Path(__file__).parent;ap=argparse.ArgumentParser();ap.add_argument('source');ap.add_argument('--output',required=True);a=ap.parse_args();src=pathlib.Path(a.source);out=pathlib.Path(a.output);out.parent.mkdir(parents=True,exist_ok=True);assert not out.exists()
def sha(f):return hashlib.file_digest(f.open('rb'),'sha256').hexdigest()
idx=max(p.glob('Corrected_Progress_*.json'),key=lambda f:int(f.stem.split('_')[-1]));receipt=next(r for r in json.loads(idx.read_text()) if r['file']==src.name);assert receipt['verified'] and sha(src)==receipt['output_sha']
raw=json.loads((p/'Fenrix_Official_New_Events_Staged.json').read_text());key=collections.defaultdict(list)
for r in raw:key[(r['ticker'],dt.date.fromisoformat(r['trade_date']))].append(r)
pf=pq.ParquetFile(src);name='recovery_news_events_json';field=pf.schema_arrow.field(name);assert name in pf.schema_arrow.names;seen=set();added=0;new_dates=0;selected={}
def transform(b):
 global added,new_dates
 vals=b[name].to_pylist();tick=b['ticker'].to_pylist();dates=b['trade_date'].to_pylist();i1=b['sec_cik'].to_pylist();i2=b['recovery_sec_cik'].to_pylist()
 for j,k in enumerate(zip(tick,dates)):
  if k not in key:continue
  assert k not in seen;seen.add(k);old=json.loads(vals[j]) if vals[j] else []
  ids={x['event_id'] for x in old};new=[]
  for r in key[k]:
   assert r['cik']==(i1[j] if i1[j] is not None and i1[j]>0 else i2[j]) and dt.date.fromisoformat(r['publication_date'])<k[1]
   assert r['accession'] not in (vals[j] or '') and r['event']['event_id'] not in ids
   new.append(r['event']);selected[r['accession']]=dict(ticker=k[0],trade_date=str(k[1]),event_id=r['event']['event_id'])
  if new:
   added+=len(new);new_dates+=not bool(old);vals[j]=json.dumps(old+new,ensure_ascii=False,separators=(',',':'))
 return pa.array(vals,type=field.type)
with pq.ParquetWriter(out,pf.schema_arrow,compression='zstd',use_dictionary=True) as w:
 for b in pf.iter_batches(batch_size=4096):
  arr=transform(b);cols=list(b.columns);cols[b.schema.get_field_index(name)]=arr;w.write_batch(pa.RecordBatch.from_arrays(cols,schema=b.schema))
assert added>0
q=pq.ParquetFile(out);assert q.schema_arrow==pf.schema_arrow and q.metadata.num_rows==pf.metadata.num_rows
def equal(x,y):
 if x.equals(y):return True
 if pa.types.is_floating(x.type):return pc.all(pc.fill_null(pc.or_kleene(pc.or_kleene(pc.equal(x,y),pc.and_(pc.is_nan(x),pc.is_nan(y))),pc.and_(pc.is_null(x),pc.is_null(y))),False)).as_py() is True
 return False
verification=0
for b,d in zip(pf.iter_batches(batch_size=4096),q.iter_batches(batch_size=4096)):
 for k in b.schema.names:
  if k!=name:assert equal(b[k],d[k]),k
 for j,(t,date) in enumerate(zip(b['ticker'].to_pylist(),b['trade_date'].to_pylist())):
  before=b[name][j].as_py();after=d[name][j].as_py();rr=key.get((t,date))
  if not rr:assert before==after
  else:
   old=json.loads(before) if before else [];new=json.loads(after);assert new==old+[z['event'] for z in rr]
   verification+=len(rr)
assert verification==added and sha(src)==receipt['output_sha']
r=dict(file=src.name,prior_sha=receipt['output_sha'],output_sha=sha(out),output_bytes=out.stat().st_size,rows=q.metadata.num_rows,added_events=added,new_news_stock_dates=new_dates,accession_assignments=selected,all_unchanged_fields_exact=True,all_existing_news_events_preserved=True,actual_news_key_mismatches=0,original_nonnull_preserved=True)
(out.parent/(out.stem+'_official_filing_patch_receipt.json')).write_text(json.dumps(r,indent=2));print(json.dumps(r,indent=2))
