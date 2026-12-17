"""Official FDA drug recall catalyst metadata with exact dated EDGAR identity evidence."""
import csv,datetime as dt,hashlib,io,json,re,time,zipfile
from pathlib import Path
from urllib.parse import urlparse,quote
from bulk import get
FDA='https://api.fda.gov/download.json'
SEC='https://www.sec.gov/Archives/edgar/full-index/'
START,END=dt.date(2020,5,20),dt.date(2026,5,19)
CLASSES={'CLASS I':'I','CLASS II':'II','CLASS III':'III'}
ORGANIZATION=re.compile(r'\b(?:INC(?:ORPORATED)?|CORP(?:ORATION)?|LLC|LIMITED|LTD|PLC|GMBH|AG|SA|COMPANY|CO|LP|LLP)\b')
RULES=[
 ('labeling_or_packaging',r'label|packag|carton|misbrand|missing insert|incorrect strength'),
 ('potency_or_stability',r'poten|stabil|degradation|assay|dissolution|strength'),
 ('quality_or_contamination',r'contamin|sterility|particulat|impurit|specification|discolor|microbial|quality'),
 ('manufacturing_compliance',r'cgmp|gmp|manufactur|quality system|good manufacturing'),
 ('distribution_or_storage',r'distribut|storage|shipping|temperature|expired|expiry'),
 ('approval_or_safety',r'adverse|safety|unapproved|not approved|medical risk'),
]
def normalized(s):
 return ' '.join(re.findall('[A-Z0-9]+',s.upper()))
def day(s):return dt.datetime.strptime(s,'%Y%m%d').date()
def link(n):return 'https://api.fda.gov/drug/enforcement.json?search=recall_number:'+quote('"'+n+'"',safe='')
def main():
 out=Path('public-fda');out.mkdir(exist_ok=False)
 catalog=json.loads(get(FDA)); obj=catalog['results']['drug']['enforcement']
 part=obj['partitions']; assert isinstance(part,list) and 1<=len(part)<=12
 extraction_day=dt.datetime.now(dt.timezone.utc).date()
 all_rows=[]; receipts=[]
 for item in part:
  url=item['file'];p=urlparse(url)
  assert p.scheme=='https' and p.netloc=='download.open.fda.gov' and p.query=='' and re.fullmatch(r'/drug/enforcement/drug-enforcement-[0-9]{4}-of-[0-9]{4}\.json\.zip',p.path)
  b=get(url)
  assert len(b)<80_000_000
  with zipfile.ZipFile(io.BytesIO(b)) as z:
   members=[n for n in z.namelist() if re.fullmatch(r'drug-enforcement-[0-9]{4}-of-[0-9]{4}\.json',n)]
   assert len(members)==1
   batch=json.load(z.open(members[0]))['results']
  assert item.get('records') is None or int(item['records'])==len(batch)
  all_rows.extend(batch)
  receipts.append(dict(url=url,sha256=hashlib.sha256(b).hexdigest(),records=len(batch)))
 source=[]; dispo=dict(raw=len(all_rows),bad_identity_or_date=0,outside=0,in_window=0,duplicate=0,conflicting=0)
 by={}; clashes=set()
 for r in all_rows:
  try:
   d=day(r['report_date']); n=r['recall_number'].strip().upper(); event=str(r['event_id']).strip()
   assert re.fullmatch(r'D-[A-Z0-9-]{3,24}',n) and re.fullmatch(r'[0-9]{1,10}',event)
  except (ValueError,KeyError,TypeError,AssertionError,AttributeError):
   dispo['bad_identity_or_date']+=1;continue
  if not START<=d<=END:
   dispo['outside']+=1;continue
  dispo['in_window']+=1
  firm=normalized(r.get('recalling_firm') or '')
  reason=r.get('reason_for_recall') or ''
  annotations=tuple(category for category,pattern in RULES if re.search(pattern,reason,re.I))
  v=(d,n,event,firm,CLASSES.get((r.get('classification') or '').strip().upper(),''),annotations or ('other_or_unclear',))
  if n in clashes:dispo['conflicting']+=1;continue
  if n in by:
   if by[n]==v:dispo['duplicate']+=1
   else:del by[n];clashes.add(n);dispo['conflicting']+=2
  else:by[n]=v
 assert dispo['raw']==dispo['bad_identity_or_date']+dispo['outside']+dispo['in_window']
 assert dispo['in_window']==len(by)+dispo['duplicate']+dispo['conflicting']
 targets={v[3] for v in by.values() if ORGANIZATION.search(v[3])}
 history={t:{} for t in targets}; sec_receipts=[]
 for y in range(2019,2027):
  for q in range(1,5):
   if dt.date(y,3*q-2,1)>END or (y==2019 and q==1):continue
   url=f'{SEC}{y}/QTR{q}/master.zip'
   b=get(url); source_rows=0; obs=0
   with zipfile.ZipFile(io.BytesIO(b)) as z:
    with z.open('master.idx') as f:
     if not any(line.rstrip(b'\r\n')==b'CIK|Company Name|Form Type|Date Filed|Filename' for line in f):raise ValueError('Unexpected SEC public index header')
     for raw in f:
      if not raw[:1].isdigit():continue
      source_rows+=1
      chunks=raw.decode('latin-1').strip().split('|')
      if len(chunks)!=5:continue
      cik,name,form,ds,path=chunks
      if normalized(name) not in targets or form not in ('10-K','10-Q','20-F','40-F','8-K','6-K'):continue
      try:
       filed=dt.date.fromisoformat(ds);cik=int(cik)
       m=re.fullmatch(r'edgar/data/[0-9]+/([0-9]{10}-[0-9]{2}-[0-9]{6})\.txt',path)
       if not m or cik<=0 or filed>END:continue
      except ValueError:continue
      history[normalized(name)].setdefault(cik,set()).add((filed,m[1]))
      obs+=1
   sec_receipts.append(dict(url=url,sha256=hashlib.sha256(b).hexdigest(),rows=source_rows,matching_organization_observations=obs))
   time.sleep(0.15)
 columns=['fda_report_date','recall_number','fda_event_id','source_url','annotation_snapshot_date','current_classification','current_reason_categories','issuer_cik','issuer_evidence_filing_date','issuer_evidence_accession','issuer_evidence_method']
 matched=0; unmatched=0; ambiguous=0
 with (out/'FDA_Reported_Drug_Recall_Catalysts.csv').open('w',encoding='utf-8',newline='') as fp:
  writer=csv.writer(fp);writer.writerow(columns)
  for d,n,event,firm,cl,tags in sorted(by.values()):
   candidate={c:[v for v in vals if 0<(d-v[0]).days<=365] for c,vals in history.get(firm,{}).items()}
   candidate={c:v for c,v in candidate.items() if v}
   if len(candidate)==1:
    cik,items=next(iter(candidate.items())); filed,acc=max(items); matched+=1; method='exact_normalized_corporate_legal_name_and_unique_prior_recent_edgar_filer'
   elif len(candidate)>1:cik=filed=acc='';ambiguous+=1;method='ambiguous_issuer'
   else:cik=filed=acc='';unmatched+=1;method='no_exact_prior_edgar_company_identity'
   writer.writerow([d,n,event,link(n),extraction_day,cl,';'.join(tags),cik,filed,acc,method])
 p=out/'FDA_Reported_Drug_Recall_Catalysts.csv'
 b=p.read_bytes();data=list(csv.DictReader(io.StringIO(b.decode())))
 assert data and len(data)==len(by)==matched+unmatched+ambiguous and len(set(x['recall_number'] for x in data))==len(data)
 assert all(START<=dt.date.fromisoformat(x['fda_report_date'])<=END and (not x['issuer_evidence_filing_date'] or x['issuer_evidence_filing_date']<x['fda_report_date']) for x in data)
 (out/'manifest.json').write_text(json.dumps(dict(status='PASS',scope='Finance catalyst metadata; latest FDA classifications/reason groupings are snapshot annotations, not historical as-of evidence.',availability='FDA original public report date; for event presence, use only later trading sessions. Do not use current FDA annotations historically without contemporaneous confirmation.',dataset_snapshot_date=obj.get('export_date'),independent_recall_numbers=len(data),distinct_fda_events=len(set(x['fda_event_id'] for x in data)),matched=matched,ambiguous=ambiguous,unmatched=unmatched,disposition=dispo,fda_archive_receipts=receipts,sec_evidence_archive_receipts=sec_receipts,file=dict(name=p.name,bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),rows=len(data))),indent=2))
 print('Verified public recall catalyst metadata only:',len(data),matched,ambiguous,unmatched)
if __name__=='__main__':main()
