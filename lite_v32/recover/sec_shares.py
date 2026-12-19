"""Extract public, issuer-level common share counts from official SEC quarterly archives."""
import argparse,csv,datetime as dt,gzip,hashlib,io,json,os,re,time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request,urlopen
from zipfile import ZipFile

TAGS={'EntityCommonStockSharesOutstanding':0,'CommonStockSharesOutstanding':1}
FORMS={'10-K','10-K/A','10-KT','10-KT/A','10-Q','10-Q/A','10-QT','10-QT/A','20-F','20-F/A','40-F','40-F/A'}
ROOT='https://www.sec.gov/files/dera/data/financial-statement-data-sets'

def archive(period,workdir,caches,agent):
 for p in caches:
  f=p/(period+'.zip')
  if f.is_file(): return f
 if not agent: raise ValueError('Set SEC_USER_AGENT to an authorized organization and contact')
 f=workdir/(period+'.zip'); partial=f.with_suffix('.part')
 if f.is_file(): return f
 for attempt in range(3):
  try:
   with urlopen(Request(f'{ROOT}/{period}.zip',headers={'User-Agent':agent,'Accept-Encoding':'identity'}),timeout=90) as h,partial.open('wb') as out:
    from shutil import copyfileobj
    copyfileobj(h,out,1024*1024)
   if not partial.is_file() or partial.stat().st_size<1000: raise ValueError('Truncated archive')
   with ZipFile(partial) as z:
    assert {'sub.txt','num.txt'}.issubset(z.namelist())
   partial.replace(f);return f
  except HTTPError as exc:
   if exc.code in (403,404): raise
   if attempt==2: raise
   time.sleep(4*2**attempt)
  except (OSError,ValueError):
   if attempt==2: raise
   time.sleep(4*2**attempt)

def extract(path):
 def iso(s): return s[:4]+'-'+s[4:6]+'-'+s[6:8] if re.fullmatch('[0-9]{8}',s) else ''
 def data(z,n): return csv.DictReader(io.TextIOWrapper(z.open(n),encoding='utf-8',errors='replace',newline=''),delimiter='\t',quoting=csv.QUOTE_NONE)
 with ZipFile(path) as z:
  submissions={r['adsh']:(int(r['cik']),iso(r['filed']),r['form'],r['name']) for r in data(z,'sub.txt') if r['form'] in FORMS and r['cik'].isdigit() and iso(r['filed'])}
  facts=set()
  with z.open('num.txt') as src:
   header=next(src).decode('utf-8',errors='replace')
   allow=(b'\tEntityCommonStockSharesOutstanding\t',b'\tCommonStockSharesOutstanding\t')
   from itertools import chain
   selected=(row.decode('utf-8',errors='replace') for row in src if allow[0] in row or allow[1] in row)
   for r in csv.DictReader(chain((header,),selected),delimiter='\t',quoting=csv.QUOTE_NONE):
    tag=r['tag']; key=r['adsh']; date=iso(r['ddate'])
    if key not in submissions or tag not in TAGS or r['uom'].lower()!='shares' or r['qtrs']!='0' or not date or r.get('coreg') or r.get('segments'): continue
    cik,filing,form,name=submissions[key]
    if date>filing or date<'2019-01-01': continue
    try: val=float(r['value'])
    except ValueError: continue
    if not 100<=val<=1e13: continue
    facts.add((cik,date,filing,int(val),tag,key,form,name))
 m={}
 for x in facts:
  k=(x[0],x[1],x[2],x[5])
  m.setdefault(k,[]).append(x)
 rows=[]
 for v in m.values():
  priority=min(TAGS[x[4]] for x in v)
  selected=[x for x in v if TAGS[x[4]]==priority]
  if len({x[3] for x in selected})==1: rows.append(selected[0])
 with open(path,'rb') as f: digest=hashlib.file_digest(f,'sha256').hexdigest()
 return sorted(rows),digest

def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--year',type=int,action='append',required=True)
 p.add_argument('--out',type=Path,required=True);p.add_argument('--cache',type=Path,action='append',default=[])
 p.add_argument('--work',type=Path,required=True);p.add_argument('--workers',type=int,default=2);a=p.parse_args()
 a.out.mkdir(parents=True,exist_ok=True);a.work.mkdir(parents=True,exist_ok=True)
 for year in a.year:
  periods=[f'{year}q{q}' for q in range(1,5) if (year,q)<=(2026,2)]
  rows=set();receipt={}
  def get(period):return period,extract(archive(period,a.work,a.cache,os.environ.get('SEC_USER_AGENT')))
  with ThreadPoolExecutor(max_workers=a.workers) as pool:
   for period,(facts,digest) in pool.map(get,periods):
    receipt[period]={'sha256':digest,'rows':len(facts)};rows.update(facts)
    print(f'{period} {len(facts)} share facts',flush=True)
  assert receipt and all(x['rows']>100 for x in receipt.values())
  f=a.out/f'sec_reported_shares_{year}.csv.gz'
  with gzip.open(f,'wt',newline='',encoding='utf-8') as fp:
   w=csv.writer(fp);w.writerow(['cik','shares_date','filed','shares','tag','accession','form','issuer_name']);w.writerows(sorted(rows))
  (a.out/f'public_shares_receipt_{year}.json').write_text(json.dumps({'periods':receipt,'unique_facts':len(rows),'output_sha256':hashlib.sha256(f.read_bytes()).hexdigest()},indent=2)+'\n')
if __name__=='__main__': main()
