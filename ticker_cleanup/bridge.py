"""Independently prove when a pinned same-master projection may use ticker/date without ISIN."""
import argparse, csv, hashlib, json
from pathlib import Path
import duckdb

def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def name(n):return '"'+n.replace('"','""')+'"'
def main():
 p=argparse.ArgumentParser(description=__doc__)
 for f in ('master-index','projection-dir','edition-plan','classified','out','receipt'):
  p.add_argument('--'+f,type=Path,required=True)
 a=p.parse_args()
 idx=json.loads(a.master_index.read_text()); plan=json.loads(a.edition_plan.read_text())
 pin=sha(a.master_index)
 if plan.get('master_index_sha256')!=pin or not plan.get('editions'):raise ValueError('Missing matching authoritative ancestry plan')
 parts=[]
 for spec in idx['partitions']:
  src=a.projection_dir/(spec['partition']+'.parquet')
  rec=json.loads(src.with_suffix('.json').read_text())
  if rec['source_sha']!=spec['sha256'] or rec['sha256']!=sha(src) or rec['rows']!=spec['rows']:
   raise ValueError('Invalid source projection '+spec['partition'])
  parts.append(str(src))
 d=duckdb.connect(config={'threads':'2','memory_limit':'850MB','preserve_insertion_order':False})
 d.read_parquet(parts,union_by_name=True).create_view('raw')
 d.execute("""CREATE TEMP TABLE keys AS SELECT ticker::VARCHAR ticker,trade_date::DATE trade_date,upper(trim(isin::VARCHAR)) security_id FROM raw""")
 total,unique,bad=d.execute("SELECT count(*),count(distinct(ticker,trade_date)),count(*) FILTER(WHERE ticker IS NULL OR trade_date IS NULL) FROM keys").fetchall()[0]
 if total!=unique or bad or total!=sum(x['rows'] for x in idx['partitions']): raise ValueError('Master ticker/date key not unique and complete')
 editions={}
 for e in plan['editions']:
  ed=e['edition']
  ancestor=Path(e['ancestry_receipt'])
  if sha(ancestor)!=e['ancestry_receipt_sha256']:raise ValueError('Ancestry receipt mismatch: '+ed)
  ancestry=json.loads(ancestor.read_text())
  if ancestry.get('master_index_sha256')!=pin or ancestry.get('edition')!=ed:
   raise ValueError('Edition ancestry does not pin same master: '+ed)
  if set(editions)&{ed}:raise ValueError('Duplicate edition')
  seen=set();selectors=[]; attested={x['sha256'] for x in ancestry['files']}
  for part in e['files']:
   path=Path(part['path']); fingerprint=sha(path)
   if fingerprint!=part['sha256'] or fingerprint not in attested or fingerprint in seen:
    raise ValueError('Unpinned or repeated part '+path.name)
   seen.add(fingerprint)
   if path.name.lower().endswith(('.csv','.csv.gz')):
    rel=d.read_csv(str(path),all_varchar=True,strict_mode=True)
   elif path.suffix.lower()=='.parquet':
    rel=d.read_parquet(str(path))
   else:raise ValueError('Unsupported file '+path.name)
   v=f'part_{len(selectors)}'
   rel.create_view(v,replace=True)
   k=part.get('security_id_column')
   id_=f'upper(trim({name(k)}::VARCHAR))' if k else 'NULL::VARCHAR'
   selectors.append(f'SELECT {name(part.get("ticker_column","ticker"))}::VARCHAR ticker,{name(part.get("date_column","trade_date"))}::DATE trade_date,{id_} security_id FROM {v}')
  if not seen or seen!=attested:raise ValueError('Incomplete edition '+ed)
  d.execute('CREATE OR REPLACE TEMP TABLE edition AS '+' UNION ALL '.join(selectors))
  qty,distinct,bad=d.execute("SELECT count(*),count(distinct(ticker,trade_date)),count(*) FILTER(WHERE ticker IS NULL OR trade_date IS NULL) FROM edition").fetchall()[0]
  fails=d.execute("""SELECT count(*) FROM edition e LEFT JOIN keys k USING(ticker,trade_date)
   WHERE k.ticker IS NULL OR (e.security_id IS NOT NULL AND e.security_id<>'' AND e.security_id IS DISTINCT FROM k.security_id)""").fetchall()[0][0]
  if qty!=distinct or bad or fails or (not ancestry.get('explicit_subset') and qty!=total):
   raise ValueError('Cross-edition key integrity failed: '+ed)
  editions[ed]={'source_keys':qty,'parts':len(seen),'all_unique':True,'master_parent_verified':True,'ancestry_sha256':sha(ancestor)}
 d.read_csv(str(a.classified),all_varchar=True,strict_mode=True).create_view('classified')
 failures=d.execute("""SELECT count(*) FROM classified c LEFT JOIN keys k ON c.ticker=k.ticker AND c.trade_date::DATE=k.trade_date
  WHERE k.ticker IS NULL OR nullif(trim(c.security_id),'') IS NULL OR c.security_id IS DISTINCT FROM k.security_id
  OR c.decision<>'exclude_confirmed'""").fetchall()[0][0]
 if failures:raise ValueError('Classifier must supply exact master identity for every bridging decision')
 # For these exact active editions only, a date/ticker identifies the identical original row.
 # If the edition does preserve an ISIN the earlier check guarantees there is no conflict.
 tmp=a.out.with_suffix('.tmp')
 d.execute("""COPY (SELECT * REPLACE('' AS security_id) FROM classified ORDER BY trade_date,ticker)
 TO ? (FORMAT CSV,HEADER)""",[str(tmp)])
 tmp.replace(a.out)
 a.receipt.write_text(json.dumps({'master_index_sha256':pin,'master_keys':total,'keys_unique':True,
  'edition_input_plan_sha256':sha(a.edition_plan),'editions':editions,'input_decision_sha256':sha(a.classified),
  'output_sha256':sha(a.out),'status':'PASS'},indent=2)+'\n')
if __name__=='__main__':main()
