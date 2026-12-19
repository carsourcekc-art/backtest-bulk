import argparse, datetime as dt, hashlib,json,time
from pathlib import Path
import duckdb
p=argparse.ArgumentParser();p.add_argument('index',type=Path);p.add_argument('parts',type=Path);p.add_argument('out',type=Path);a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
idx=json.loads(a.index.read_text())
files=[]; skipped=[]
for x in idx['partitions']:
 f=a.parts/(x['partition']+'.parquet'); r=f.with_suffix('.json')
 if not(f.exists() and r.exists()):skipped.append(x['partition']);continue
 for attempt in range(4):
  c=json.loads(r.read_text())
  with f.open('rb') as h: sha=hashlib.file_digest(h,'sha256').hexdigest()
  if c['source_sha']==x['sha256'] and sha==c['sha256']:break
  time.sleep(.25)
 else:raise ValueError(f'input checksum does not match pin: {f}')
 files.append(str(f))
assert files
db=duckdb.connect(config={'threads':'1','memory_limit':'500MB','temp_directory':str(a.out/'spill')})
r=db.read_parquet(files, union_by_name=True);r.create_view('base');cols=set(r.columns)
def col(s):return '"'+s+'"' if s in cols else 'NULL'
def d(s):return 'try_cast('+col(s)+' AS DATE)'
def v(s):return 'try_cast('+col(s)+' AS VARCHAR)'
def n(s):return 'try_cast('+col(s)+' AS INTEGER)'
def one(s):
 if s not in cols:return 'NULL'
 t=str(r.types[r.columns.index(s)])
 return 'CASE WHEN len('+col(s)+')=1 THEN '+col(s)+'[1] END' if t.endswith('[]') else v(s)
specs=[
 ('FDA','FDA drug approval','fda_latest_public_date',v('fda_latest_event_id'),"FDA approved a drug application",v('fda_latest_application'),r'[A-Z0-9:._/-]{4,100}',False),
 ('FDA','FDA drug recall','fda_recall_latest_report_date',v('fda_recall_latest_event_id'),"FDA published a drug recall report",'NULL',r'[0-9]{1,12}',True),
 ('FDA','FDA device recall','fda_device_recall_latest_report_date',one('fda_device_recall_latest_event_ids'),"FDA published a medical device recall report",'NULL',r'[0-9]{1,12}',True),
 ('FDA','FDA PMA notice','fda_pma_verified_notice_on',one('fda_pma_original_application_ids'),"FDA published a premarket approval notice",'NULL',r'[A-Za-z0-9._/-]{4,50}',False),
 ('SEC','SEC trading suspension','sec_suspension_latest_publication_date',v('sec_suspension_latest_release_number'),"SEC published a trading suspension order",'NULL',r'34-[0-9]{4,10}',True),
 ('SEC','SEC litigation release','sec_litigation_latest_publication_date',one('sec_litigation_release_numbers'),"SEC published a civil litigation release associated with this issuer; not a finding",'NULL',r'(LR-)?[0-9]{4,10}',False),
 ('SEC','SEC earnings filing','sec_original_earnings_8k_latest_public_date',one('sec_original_earnings_8k_accessions'),"Issuer filed an original Form 8-K disclosing results of operations; no surprise or direction inferred",'NULL',r'[0-9]{10}-?[0-9]{2}-?[0-9]{6}',False),
]
def s(t):return "'"+t.replace("'","''")+"'"
q=[]
for src,k,day,id_,title,detail,fmt,neg in specs:
 q.append(f"""SELECT upper(trim(ticker)) ticker, trade_date::DATE observed_on, {d(day)} public_on,
 {id_}::VARCHAR source_event_id, {s(src)} AS source, {s(k)} AS kind, {s(title)}||
 CASE WHEN regexp_full_match({detail}::VARCHAR,'[A-Za-z0-9]{{3,30}}') THEN ' ('||{detail}||')' ELSE '' END AS title,
 {str(neg).lower()} AS negative_candidate, {s(fmt)} AS fmt FROM base WHERE {d(day)} IS NOT NULL""")
db.execute("CREATE TEMP TABLE event_candidates AS "+" UNION ALL ".join(q))
db.execute("""CREATE TEMP TABLE sessions AS SELECT DISTINCT trade_date::DATE d FROM base;
CREATE TEMP TABLE uniq AS SELECT ticker,public_on,source_event_id,source,kind,arg_min(title,observed_on) title,negative_candidate,min(observed_on) observed_on
FROM event_candidates WHERE observed_on>=public_on AND regexp_full_match(source_event_id,fmt) AND ticker<>''
GROUP BY ALL;
CREATE TEMP TABLE conflicts AS SELECT ticker,source,kind,source_event_id FROM uniq GROUP BY ALL HAVING count(distinct public_on)>1;
CREATE TEMP TABLE dated AS SELECT u.* FROM uniq u ANTI JOIN conflicts c USING(ticker,source,kind,source_event_id);
CREATE TEMP TABLE qualified AS SELECT ticker,public_on,d eligible_on,title,source,kind,source_event_id,
sha256(ticker||'|'||source||'|'||kind||'|'||source_event_id||'|'||public_on::VARCHAR) event_key,
true major_candidate,negative_candidate
FROM dated ASOF LEFT JOIN sessions ON dated.public_on<sessions.d WHERE d IS NOT NULL AND date_diff('day',public_on,d) BETWEEN 1 AND 7""")
assert db.execute("SELECT count(*)=count(distinct event_key) AND count(*)=count(*) FILTER(WHERE eligible_on>public_on) FROM qualified").fetchone()[0]
o=a.out/'structured.parquet';tmp=o.with_suffix('.tmp')
db.execute("COPY (SELECT * FROM qualified ORDER BY ticker,eligible_on,event_key) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",[str(tmp)]);tmp.replace(o)
def qa(q):return db.execute(q).fetchall()
audit={'projections':len(files),'pending_partitions':skipped,'status':'COMPLETE' if not skipped else 'PARTIAL',
 'accepted':dict(qa("SELECT kind,count(*) FROM qualified GROUP BY kind")),
 'rejected_observation_rows':qa("""SELECT kind,CASE WHEN observed_on<public_on THEN 'future' WHEN source_event_id IS NULL THEN 'missing_or_ambiguous_id' ELSE 'invalid_id' END reason,count(*) FROM event_candidates WHERE observed_on<public_on OR source_event_id IS NULL OR NOT regexp_full_match(source_event_id,fmt) GROUP BY ALL"""),
 'observations_before_dedup':qa("SELECT kind,count(*) FROM event_candidates WHERE observed_on>=public_on AND regexp_full_match(source_event_id,fmt) GROUP BY kind"),
 'conflicting_source_event_ids':dict(qa('SELECT kind,count(*) FROM conflicts GROUP BY kind')),'unqualified_classes':{},'timing':'Next observed US trading session after independently dated public source, never assume a gap above 7 days is one session. Partial projection snapshots must be reconciled with the complete run.'}
gaps={'Analyst action':('alphadojo_analyst_events_30d','Only rolling count or undated latest label; no attributable publication date.'),
'Form D financing':('last_form_d_filed_on','No offering accession or terms paired to the exact date.'),
'Insider transactions':('sec_insider_transactions','Daily flow without attributable source public filing date.'),
'13D/13G disclosure':('sec_13d_latest_source_filing_available_on','First availability only, no distinct original publication date available here.'),
'13F ownership':('sec13f_latest_available_filing_date','Aggregate snapshot, not discrete qualifying catalyst or ownership share.')}
for k,(c,why) in gaps.items():
 audit['unqualified_classes'][k]={'observation_rows':qa(f"SELECT count(*) FROM base WHERE {col(c)} IS NOT NULL"+(f' AND {n(c)}>0' if c.endswith('transactions') or c.endswith('30d') else ''))[0][0],'reason':why}
db.execute("""COPY (SELECT ticker,observed_on,public_on,source,kind, CASE WHEN observed_on<public_on THEN 'future' WHEN source_event_id IS NULL THEN 'missing_or_ambiguous_id' ELSE 'invalid_id' END reason
FROM event_candidates WHERE observed_on<public_on OR source_event_id IS NULL OR NOT regexp_full_match(source_event_id,fmt)) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)""",[str(a.out/'structured_unqualified_observations.parquet')])
with o.open('rb') as h:audit['output_sha256']=hashlib.file_digest(h,'sha256').hexdigest()
(a.out/'structured_audit.json').write_text(json.dumps(audit,indent=2)+'\n')
print(json.dumps({k:v for k,v in audit.items() if k!='pending_partitions'}))
