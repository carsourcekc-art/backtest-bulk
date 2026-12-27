"""Validate and append exact dated SEC, insider and BDC recovery to a pinned Parquet partition."""
import argparse,pathlib,json,hashlib,decimal,duckdb,pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
ap=argparse.ArgumentParser();ap.add_argument('source');ap.add_argument('--expected-sha',required=True);ap.add_argument('--output-dir',required=True);ap.add_argument('--evidence-dir',required=True);ap.add_argument('--equivalence-map',default=str(pathlib.Path(__file__).with_name('equivalence_map.json')));a=ap.parse_args()
root=pathlib.Path(a.evidence_dir);src=pathlib.Path(a.source);dest=pathlib.Path(a.output_dir);dest.mkdir(exist_ok=True,parents=True)
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
assert sha(src)==a.expected_sha
f=root/'SEC_Direct_Official_Financial_Timeline.parquet';r=json.loads((root/'SEC_Direct_Official_Timeline_Receipt.json').read_text());assert sha(f)==r['sha256']
eq=json.loads(pathlib.Path(a.equivalence_map).read_text())
pf=pq.ParquetFile(src);existing=pf.schema_arrow.names;n=pf.metadata.num_rows
ident=root/'Recovery_Historical_Identity_Overlay.parquet';ir=json.loads((root/'Recovery_Historical_Identity_Receipt.json').read_text());assert sha(ident) in [v for v in ir.values() if isinstance(v,str)], 'identity checksum missing or changed'
keys=pf.read(columns=['ticker','trade_date','sec_cik','recovery_sec_cik']).to_pylist(); dates=[r['trade_date'] for r in keys]; candidate=pq.read_table(ident,filters=[('trade_date','>=',min(dates)),('trade_date','<=',max(dates))]).to_pylist(); mapping={(r['ticker'],r['trade_date']):r['recovered_sec_cik'] for r in candidate}
assert len({(r['ticker'],r['trade_date']) for r in keys})==n
for row in keys:
 expected=None if row['sec_cik'] is not None and row['sec_cik']>0 else mapping.get((row['ticker'],row['trade_date']))
 assert row['recovery_sec_cik']==expected, ('historical identity alignment failed',row['ticker'],row['trade_date'])

db=duckdb.connect();db.execute("set threads=1;set memory_limit='1150MB';set preserve_insertion_order=true")
quote=lambda s:'"'+s.replace('"','""')+'"'
db.execute("create temp view timeline as select * from read_parquet("+repr(str(f))+")")
metrics=db.execute("select distinct typ,item_name from timeline order by 1,2").fetchall();maps={f"recovery_{typ}_{item}":sorted(set(eq[f"recovery_{typ}_{item}"]) & set(existing)) for typ,item in metrics}
assert set(maps)<=set(existing),set(maps)-set(existing)
cols=sorted(set(maps)|{c for v in maps.values() for c in v});assert set(cols)<=set(existing)
db.execute("create temp table base as select file_row_number rid,ticker,trade_date,case when sec_cik>0 then sec_cik else recovery_sec_cik end join_cik,"+",".join(map(quote,cols))+" from read_parquet(?,file_row_number=true)",[str(src)])
assert db.execute("select count(*),count(distinct(ticker,trade_date)) from base").fetchone()==(n,n)
prov_old=pf.read(columns=['recovery_financial_provenance']).column(0).to_pylist();prov={i:json.loads(x) for i,x in enumerate(prov_old) if x};mod={};counts={};precision_exclusions={};affected=set()
for typ,item in metrics:
 field=f"recovery_{typ}_{item}"; missing=" AND ".join(f'b.{quote(c)} IS NULL' for c in maps[field]+[field]);horizon=460 if typ=='annual' else 180
 q=f"""select b.rid,t.item_value,t.period_end,t.public_on,t.adsh,t.tag from base b asof left join (select * from timeline where typ=? and item_name=?) t on b.join_cik=t.cik and b.trade_date>t.public_on where t.item_value is not null and date_diff('day',t.period_end,b.trade_date) between 0 and {horizon} and {missing} order by b.rid"""
 rows=db.execute(q,[typ,item]).to_arrow_table().to_pylist()
 if not rows:counts[field]=0;continue
 vals=pf.read(columns=[field]).column(0).to_pylist();ty=pf.schema_arrow.field(field).type
 added=0
 for row in rows:
  value=row['item_value']
  if pa.types.is_decimal(ty):
   with decimal.localcontext() as ctx:
    ctx.prec=80
    rounded=value.quantize(decimal.Decimal(1).scaleb(-ty.scale))
    if rounded!=value or len(rounded.as_tuple().digits)>ty.precision:
     precision_exclusions[field]=precision_exclusions.get(field,0)+1;continue
    value=rounded
  i=row['rid'];assert vals[i] is None;vals[i]=value;affected.add(i);assert field not in prov.setdefault(i,{})
  prov[i][field]=[str(row['period_end']),str(row['public_on']),row['adsh'],row['tag']];added+=1
 if added:mod[field]=pa.array(vals,type=ty)
 counts[field]=added
if affected:mod['recovery_financial_provenance']=pa.array([json.dumps(prov[i],sort_keys=True,separators=(',',':')) if i in affected else prov_old[i] for i in range(n)],type=pa.string())
insroot=root; ins_receipt=json.loads((insroot/'SEC_Insider_Recovered_Receipt.json').read_text())
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
daily=insroot/'SEC_Insider_Recovered_Daily_Increment.parquet';accessions=insroot/'SEC_Insider_Recovered_Accession_Assignments.parquet';assert sha(daily)==ins_receipt['daily_sha'] and sha(accessions)==ins_receipt['assignments_sha']
manifest={r['file']:r for r in json.loads((insroot/'Insider_Physical_Partition_Manifest.json').read_text())}; expected=manifest.get(src.name,{'rows':0,'filings':0})
dt=pq.read_table(daily);fields=[f for f in dt.schema if f.name not in ('ticker','trade_date')];lookup={(r['ticker'],r['trade_date']):r for r in dt.to_pylist()};assert len(lookup)==dt.num_rows
ev={}
for r in pq.read_table(accessions).to_pylist():
 assert r['public_date']<r['trade_date'];ev.setdefault((r['ticker'],r['trade_date']),[]).append({'accession':r['accession_number'],'public_on':r['public_date'].isoformat(),'cik':r['cik'],'document_type':r['document_type']})
assert set(ev)==set(lookup)
fields=[pa.field(f.name,f.type,nullable=True) for f in fields]+[pa.field('recovery_sec_insider_accessions_json',pa.string())]
bdcroot=root;br=json.loads((bdcroot/'SEC_BDC_Qualification_Receipt.json').read_text());bf=bdcroot/'SEC_BDC_Dated_Daily_Fields.parquet';assert sha(bf)==br['daily_sha']
bm={r['file']:r for r in json.loads((bdcroot/'BDC_Physical_Partition_Manifest.json').read_text())};be=bm.get(src.name,{'values':0,'dates':0})
bdc={};bp={}
for r in pq.read_table(bf).to_pylist():
 k=(r['ticker'],r['trade_date']);assert r['public_on']<r['trade_date']; f='recovery_'+r['field'];v=bdc.setdefault(k,{});assert f not in v;v[f]=r['value'];bp.setdefault(k,{})[f]={'period_end':r['period_end'].isoformat(),'public_on':r['public_on'].isoformat(),'accessions':r['accessions'],'tag':r['tag'],'unit':r['unit'],'quarters':r['quarters']}
assert sum(len(v) for v in bdc.values())==br['daily_numeric_values'] and len(bdc)==br['daily_stock_dates']
bdcfields=[pa.field('recovery_'+x,pa.float64()) for x in sorted(br['field_counts'])]+[pa.field('recovery_bdc_provenance_json',pa.string())]
assert not set(existing)&{f.name for f in fields+bdcfields}
schema=pa.schema(list(pf.schema_arrow)+fields+bdcfields,metadata=pf.schema_arrow.metadata)
output=dest/src.name;tmp=output.with_suffix('.tmp');assert not output.exists();off=hits=filings=bdchits=bdcvalues=0;keys=set();bkeys=set()
with pq.ParquetWriter(tmp,schema,compression='zstd',use_dictionary=True) as w:
 for b in pf.iter_batches(batch_size=4096):
  cols=[mod[k].slice(off,len(b)) if k in mod else b[k] for k in existing]
  ks=list(zip(b['ticker'].to_pylist(),b['trade_date'].to_pylist()));match=[lookup.get(k) for k in ks]
  k2=[k for k,m in zip(ks,match) if m is not None];assert not keys.intersection(k2) and len(set(k2))==len(k2);keys.update(k2);hits+=len(k2)
  filings+=sum(m['recovery_sec_insider_filings'] for m in match if m is not None)
  arrays=[pa.array([m.get(f.name) if m is not None else None for m in match],type=f.type) for f in fields[:-1]]
  arrays.append(pa.array([json.dumps(ev[k],sort_keys=True,separators=(',',':')) if k in ev else None for k in ks],type=pa.string()))
  matches=[bdc.get(k) for k in ks];kb=[k for k,m in zip(ks,matches) if m is not None];assert not bkeys.intersection(kb) and len(set(kb))==len(kb);bkeys.update(kb);bdchits+=len(kb);bdcvalues+=sum(len(m) for m in matches if m is not None)
  arrays.extend(pa.array([m.get(f.name) if m is not None else None for m in matches],type=f.type) for f in bdcfields[:-1])
  arrays.append(pa.array([json.dumps(bp[k],sort_keys=True,separators=(',',':')) if k in bp else None for k in ks],type=pa.string()))
  w.write_batch(pa.RecordBatch.from_arrays(cols+arrays,schema=schema));off+=len(b)
assert off==n and hits==expected['rows'] and filings==expected['filings'] and bdchits==be['dates'] and bdcvalues==be['values']
q=pq.ParquetFile(tmp);assert q.metadata.num_rows==n and q.schema_arrow==schema
def same(x,y):
 if x.equals(y):return True
 if pa.types.is_floating(x.type):return pc.all(pc.fill_null(pc.or_kleene(pc.or_kleene(pc.equal(x,y),pc.and_(pc.is_nan(x),pc.is_nan(y))),pc.and_(pc.is_null(x),pc.is_null(y))),False)).as_py() is True
 return False
seen=0
for b,d in zip(pf.iter_batches(batch_size=4096),q.iter_batches(batch_size=4096)):
 assert len(b)==len(d)
 for j,k in enumerate(existing):
  x,y=b.column(j),d.column(j)
  if k not in mod:assert same(x,y),f'prior field changed {k} row {seen}'
  elif k=='recovery_financial_provenance':
   for u,v in zip(x.to_pylist(),y.to_pylist()):
    if u:assert all(json.loads(v)[k]==z for k,z in json.loads(u).items())
  else:mask=pc.is_valid(x);assert same(x.filter(mask),y.filter(mask)),k
 ks=list(zip(d['ticker'].to_pylist(),d['trade_date'].to_pylist())); match=[lookup.get(k) for k in ks]
 for f in fields[:-1]:assert d[f.name].equals(pa.array([m.get(f.name) if m is not None else None for m in match],type=f.type)),f.name
 assert d['recovery_sec_insider_accessions_json'].equals(pa.array([json.dumps(ev[k],sort_keys=True,separators=(',',':')) if k in ev else None for k in ks],type=pa.string()))
 matches=[bdc.get(k) for k in ks]
 for f in bdcfields[:-1]:assert d[f.name].equals(pa.array([m.get(f.name) if m is not None else None for m in matches],type=f.type)),f.name
 assert d['recovery_bdc_provenance_json'].equals(pa.array([json.dumps(bp[k],sort_keys=True,separators=(',',':')) if k in bp else None for k in ks],type=pa.string()))
 seen+=len(b)
assert seen==n and sha(src)==a.expected_sha
for k,v in mod.items():assert same(q.read(columns=[k]).column(0).combine_chunks(),v),k
tmp.replace(output);r={'output_name':output.name,'source_sha256':a.expected_sha,'output_sha256':sha(output),'output_bytes':output.stat().st_size,'rows':n,'direct_sec_added_values':sum(counts.values()),'direct_sec_affected_days':len(affected),'new_insider_days':hits,'new_insider_filings':filings,'new_bdc_days':bdchits,'new_bdc_values':bdcvalues,'new_fields':len(fields+bdcfields),'all_increment_values_equal':True,'field_counts':counts,'precision_exclusions':precision_exclusions,'precision_excluded_values':sum(precision_exclusions.values()),'all_preexisting_nonnull_values_preserved':True,'all_unchanged_fields_equal':True,'public_dates_before_trading':True}
(dest/(output.stem+'_final_recovery_receipt.json')).write_text(json.dumps(r,indent=2));print(json.dumps(r,indent=2),flush=True)
