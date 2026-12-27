"""Count physical non-null top-level fields from Parquet stats (not a measure of quality)."""
import pathlib,json,sys,hashlib,argparse,pyarrow as pa,pyarrow.parquet as pq
p=argparse.ArgumentParser();p.add_argument('--out',required=True);p.add_argument('files',nargs='+');a=p.parse_args();out=pathlib.Path(a.out);out.mkdir(exist_ok=True,parents=True)
for i in a.files:
 f=pathlib.Path(i);q=out/(f.stem+'_field_coverage.json')
 if q.exists():continue
 p=pq.ParquetFile(f);m=p.metadata;names=p.schema_arrow.names;n=m.num_rows
 nulls={};fallback=[]
 for a in p.schema_arrow:
  if pa.types.is_nested(a.type):fallback.append(a.name);continue
  nulls[a.name]=0
 for k in range(m.num_row_groups):
  rg=m.row_group(k)
  for j in range(rg.num_columns):
   c=rg.column(j);name=c.path_in_schema
   if name not in nulls:continue
   s=c.statistics
   if s is None or s.null_count is None:
    if name not in fallback:fallback.append(name)
   else:nulls[name]+=s.null_count
 for name in fallback:nulls[name]=p.read(columns=[name]).column(0).null_count
 assert set(nulls)==set(names) and all(0<=v<=n for v in nulls.values())
 q.write_text(json.dumps({'file':f.name,'sha':hashlib.file_digest(f.open('rb'),'sha256').hexdigest(),'rows':n,'columns':[{'field':a.name,'type':str(a.type),'nonnull':n-nulls[a.name],'missing':nulls[a.name]} for a in p.schema_arrow],'note':'Physical nonnull counts; reported zeros count as populated; nonnull is not an independent accuracy or finite numeric check.'},separators=(',',':')))
 print(f.name,n,len(names),flush=True)
