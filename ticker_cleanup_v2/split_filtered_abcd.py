"""Split a validated filtered file by stable ticker hash without altering any cell."""
import argparse,collections,csv,hashlib,pathlib,json,gzip,sys,functools
from contextlib import ExitStack
from exact_filter import CsvInput, ArrowReader, arr_equal, fingerprint
@functools.lru_cache(None)
def group(s):return 'ABCD'[hashlib.sha256(('abcd-v1:'+str(s).strip().upper()).encode()).digest()[0]%4]
p=argparse.ArgumentParser();p.add_argument('--input',required=True);p.add_argument('--out',required=True);p.add_argument('--name',required=True);a=p.parse_args();src=pathlib.Path(a.input);out=pathlib.Path(a.out);dirs={g:out/g for g in 'ABCD'}
for d in dirs.values():d.mkdir(parents=True,exist_ok=True)
paths={g:d/a.name for g,d in dirs.items()};assert all(not v.exists() for v in paths.values());counts=collections.Counter()
if src.suffix=='.parquet':
 import pyarrow as pa,pyarrow.parquet as pq
 f=pq.ParquetFile(src);schema=f.schema_arrow;idx=schema.names.index('ticker')
 with ExitStack() as st:
  writers={g:st.enter_context(pq.ParquetWriter(path,schema,compression='zstd',store_schema=True,use_compliant_nested_type=False)) for g,path in paths.items()}
  for b in f.iter_batches(batch_size=2048):
   gs=[group(v) for v in b.column(idx).to_pylist()]
   for g,w in writers.items():
    sub=b.filter(pa.array([x==g for x in gs],type=pa.bool_()));counts[g]+=sub.num_rows
    if sub.num_rows:w.write_batch(sub)
 readers={g:ArrowReader(pq.ParquetFile(path)) for g,path in paths.items()};assert all(r.pf.schema_arrow.equals(schema,check_metadata=True) for r in readers.values())
 for b in f.iter_batches(batch_size=2048):
  gs=[group(v) for v in b.column(idx).to_pylist()]
  for g,r in readers.items():
   sub=b.filter(pa.array([x==g for x in gs],type=pa.bool_()));n=sub.num_rows
   if n:
    actual=r.read(n);assert all(arr_equal(pa,x,y) for x,y in zip(sub.columns,actual.columns))
 assert all(r.finished() for r in readers.values());assert sum(counts.values())==f.metadata.num_rows
else:
 s=CsvInput(src,str(src));h,raw=s.read();i=h.index('ticker');
 with ExitStack() as st:
  w={g:st.enter_context(path.open('wb')) for g,path in paths.items()}
  for k in w.values():k.write(raw)
  while True:
   try:r,raw=s.read()
   except StopIteration:break
   g=group(r[i]);w[g].write(raw);counts[g]+=1
 s.close();s=CsvInput(src,str(src));h,raw=s.read();readers={g:CsvInput(path,str(path)) for g,path in paths.items()};assert all(r.read()[1]==raw for r in readers.values())
 while True:
  try:r,raw=s.read()
  except StopIteration:break
  assert readers[group(r[i])].read()[1]==raw
 for r in readers.values():
  try:r.read();raise ValueError('extra row in group')
  except StopIteration:pass
  r.close()
 s.close()
print(json.dumps({'source':fingerprint(src),'groups':{g:{'rows':counts[g],**fingerprint(path)} for g,path in paths.items()},'status':'validated'}))
