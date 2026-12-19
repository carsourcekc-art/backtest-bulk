"""Prepare compact immutable, date-safe Lite event pool from checksum-pinned source descriptors."""
import argparse,hashlib,json,re
from pathlib import Path
import duckdb
q=lambda x:"'"+str(x).replace("'","''")+"'"
ident=lambda x:'"'+x.replace('"','""')+'"'
def sha(x):
 with open(x,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
MAJOR=r'\b(fda approv|phase (3|iii)|pivotal trial|definitive (merger|agreement)|acqui(re|sition)|tender offer|bankrupt|chapter 11|clinical hold|complete response letter|regulatory rejection|recall|trading suspension|delisting|fraud charges|earnings surprise|raises (full year )?guidance)'
NEG=r'\b(bankrupt|chapter 11|clinical hold|complete response letter|regulatory rejection|fails? (the )?primary endpoint|recall|trading suspension|delist|going concern|fraud charges|cuts? (full year )?guidance|large impairment)'
def main():
 p=argparse.ArgumentParser();p.add_argument('manifest',type=Path);p.add_argument('out',type=Path)
 a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
 c=duckdb.connect(config={'threads':1,'memory_limit':'800MB','temp_directory':str(a.out/'spill'),'max_temp_directory_size':'1GB','preserve_insertion_order':False})
 c.execute('SET partitioned_write_flush_threshold=8192')
 parts=[]; expect={}
 for s in json.loads(a.manifest.read_text())['inputs']:
  f=Path(s['path']);assert sha(f)==s['sha256'],f
  ch=s['columns']; d=lambda k:'NULL' if not ch.get(k) else ident(ch[k])
  avail=f'CAST({d("first")} AS DATE)' if ch.get('first') else f'CAST({d("public")} AS DATE)+1'
  st=q(s['source']);assert s['source'] not in expect or expect[s['source']]==s['kind']
  expect[s['source']]=s['kind']
  parts.append(f'''SELECT upper(trim(CAST({d("ticker")} AS VARCHAR))) ticker, CAST({d("public")} AS DATE) public_on,
   {avail} eligible_on, trim(CAST({d("title")} AS VARCHAR)) title, {st} source,
   {q(s['kind'])} kind, CAST({d("event_id")} AS VARCHAR) source_event_id
   FROM read_parquet({q(f)})''')
 assert parts
 c.execute('CREATE VIEW source AS '+' UNION ALL '.join(parts))
 c.execute('''CREATE VIEW clean AS SELECT *,
 trim(regexp_replace(lower(title),'[^a-z0-9]+',' ','g')) norm FROM source
 WHERE public_on IS NOT NULL AND eligible_on IS NOT NULL AND eligible_on>public_on AND coalesce(ticker,'')<>'' AND coalesce(title,'')<>''
 AND NOT regexp_matches(lower(title),'https?://|www\\.')''')
 # Identical story wording (including punctuation/case differences), with a few unmistakable
 # wire prefixes removed. Different wording remains distinct rather than guessing equivalence.
 scratch=a.out/'Bucket_Input'
 c.execute(f"COPY (SELECT *, hash(ticker)%32 AS bucket FROM clean) TO {q(scratch)} (FORMAT PARQUET,COMPRESSION ZSTD,PARTITION_BY(bucket),ROW_GROUP_SIZE 16384)")
 dest=a.out/'pool';dest.mkdir(exist_ok=True)
 for b in sorted(scratch.glob('bucket=*')):
  c.execute(f"CREATE OR REPLACE VIEW clean_bucket AS SELECT * FROM read_parquet({q(str(b/'*.parquet'))})")
  c.execute(f'''CREATE OR REPLACE TEMP TABLE ordered AS WITH semantic AS (
 SELECT * REPLACE(regexp_replace(norm,'^(reuters|pr newswire|business wire|globe newswire|accesswire) ','') AS norm) FROM clean_bucket
 ), timestamps AS (
 SELECT *,lag(eligible_on) OVER(PARTITION BY ticker,kind,norm ORDER BY eligible_on,public_on,source,title) prior
 FROM semantic WHERE norm<>''
 ), islands AS (
 SELECT *,sum(CASE WHEN prior IS NULL OR eligible_on-prior>7 THEN 1 ELSE 0 END)
 OVER(PARTITION BY ticker,kind,norm ORDER BY eligible_on,public_on,source,title ROWS UNBOUNDED PRECEDING) cluster
 FROM timestamps
 ) SELECT ticker,public_on,eligible_on,title,source,kind,
 sha256(ticker||'|'||kind||'|'||norm||'|'||eligible_on::VARCHAR) event_key,
 regexp_matches(norm,{q(MAJOR)}) AS major_candidate, regexp_matches(norm,{q(NEG)}) AS negative_candidate
 FROM islands QUALIFY row_number() OVER(PARTITION BY ticker,kind,norm,cluster ORDER BY eligible_on,public_on,source,title)=1''')
  pool=dest/(b.name+'.parquet')
  c.execute(f'COPY (SELECT * FROM ordered ORDER BY ticker,eligible_on,event_key) TO {q(pool)} (FORMAT PARQUET,COMPRESSION ZSTD)')
  print('done',b.name,flush=True)
 import shutil
 shutil.rmtree(scratch)
 c.execute('DROP TABLE ordered')
 c.execute(f'CREATE VIEW ordered AS SELECT * FROM read_parquet({q(str(dest/"*.parquet"))})')
 counts=lambda t:dict(c.execute(f'SELECT source,count(*) FROM {t} GROUP BY source').fetchall())
 records=dict(input_counts=counts('source'),accepted_before_dedup=counts('clean'),retained_event_representation=counts('ordered'),
 input_source_kinds=expect,total_rows=c.execute('select count(*) from ordered').fetchone()[0],out_sha256={p.name:sha(p) for p in sorted(dest.glob('*.parquet'))})
 (a.out/'Event_Coverage.json').write_text(json.dumps(records,indent=2)+'\n')
 print(json.dumps(records))
if __name__=='__main__':main()
