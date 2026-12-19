"""Reproject existing verified broad intermediate files safely; do not touch originals."""
import json,hashlib,sys
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from projection_columns import NAMES
def sha(p):
 with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
for rece in sorted(Path(sys.argv[1]).glob('*.json')):
 r=json.loads(rece.read_text()); p=rece.with_suffix('.parquet')
 col=[x for x in r['selected_columns'] if x in NAMES]
 if len(col)==len(r['selected_columns']):continue
 if sha(p)!=r['sha256']:continue
 t=p.with_suffix('.compact');pf=pq.ParquetFile(p)
 with pq.ParquetWriter(t,pa.schema([pf.schema_arrow.field(x) for x in col]),compression='zstd') as w:
  for b in pf.iter_batches(batch_size=16384,columns=col,use_threads=False):w.write_batch(b)
 assert pq.ParquetFile(t).metadata.num_rows==r['rows']
 n=p.stat().st_size-t.stat().st_size
 r['selected_columns']=col;r['sha256']=sha(t);rt=rece.with_suffix('.compactjson');rt.write_text(json.dumps(r))
 t.replace(p);rt.replace(rece)
 print(p.name,n,flush=True)
