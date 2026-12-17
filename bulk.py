"""Download and normalize pinned source archives, not a master database writer."""
import argparse, csv, hashlib, io, json, lzma, os, re, time, tempfile, zipfile
from datetime import date, datetime, timezone
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
import subprocess
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlparse

START, END = date(2020,5,20), date(2026,5,19)
SEC='https://www.sec.gov/data-research/sec-markets-data/'
Q={'formd':'form-d-data-sets','holdings':'form-13f-data-sets','notes':'financial-statement-notes-data-sets','rega':'regulation-a-data-sets'}
HF='https://huggingface.co/datasets/luckycat37/financial-news-dataset/resolve/6d997eb7c8293502ac3533fe559285531f5c3619/'
FACT='https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip'
TABLES={'formd':{'FORMDSUBMISSION','ISSUERS','OFFERING','RELATEDPERSONS','RECIPIENTS','SIGNATURES'},'holdings':{'SUBMISSION','COVERPAGE','INFOTABLE','OTHERMANAGER','OTHERMANAGER2','SUMMARYPAGE','SIGNATURE'},'notes':{'SUB','TAG','NUM','PRE','DIM','REN','CAL','TXT'}}
def get(url, dest=None):
    ua=os.getenv('SEC_USER_AGENT','') if urlparse(url).hostname=='www.sec.gov' else 'HistoricalSourceRunner/1.0'
    if not ua: raise RuntimeError('Set SEC_USER_AGENT to an identifying organization and contact email per SEC fair access rules.')
    for i in range(4):
        try:
            with urlopen(Request(url,headers={'User-Agent':ua}),timeout=120) as r:
                if dest is None: return r.read()
                h=hashlib.sha256()
                with open(dest,'wb') as f:
                    while b:=r.read(1024*1024): h.update(b); f.write(b)
                return h.hexdigest()
        except HTTPError as e:
            if e.code not in (408,429,500,502,503,504) or i==3: raise
            wait=e.headers.get('Retry-After','')
            time.sleep(int(wait) if wait.isdigit() else 3*2**i)
        except (URLError,TimeoutError):
            if i==3: raise
            time.sleep(3*2**i)

class Links(HTMLParser):
    def __init__(self): super().__init__(); self.urls=[]
    def handle_starttag(self,tag,attrs):
        href=dict(attrs).get('href','')
        if tag=='a' and href.lower().endswith('.zip'): self.urls.append(urljoin(SEC,href))

def archives(source):
    if source=='companyfacts': return [FACT]
    if source=='news': return [HF+f'{y}_processed.json.xz' for y in range(2020,2024)]
    p=Links(); p.feed(get(SEC+Q[source]).decode())
    out=[]
    for u in p.urls:
        if urlparse(u).hostname!='www.sec.gov': continue
        n=PurePosixPath(urlparse(u).path).name.lower()
        years=[int(x) for x in re.findall(r'(?:19|20)[0-9]{2}',n)]
        if not any(2020<=y<=2026 for y in years): continue
        mt=re.search(r'20(20|26)q([1-4])',n)
        if mt and (mt.groups() in [('20','1'),('26','3'),('26','4')]): continue
        out.append(u)
    if len(set(out))<20: raise ValueError(f'Unexpected incomplete SEC index: {len(set(out))} archives')
    return sorted(set(out))

def valid(s):
    if not s: return False
    try: return START<=date.fromisoformat(s[:10])<=END
    except ValueError: return False

def write_json_rows(rows,out):
    import pyarrow as pa, pyarrow.parquet as pq
    schema=pa.schema([('key',pa.string()),('available_date',pa.string()),('payload_json',pa.large_string())])
    seen=0; chunk=[]
    with pq.ParquetWriter(out,schema,compression='zstd') as w:
        for k,d,r in rows:
            chunk.append((str(k),str(d),json.dumps(r,ensure_ascii=False,separators=(',',':'))));seen+=1
            if len(chunk)==10000:
                w.write_table(pa.Table.from_arrays(list(map(list,zip(*chunk))),schema=schema));chunk.clear()
        if chunk: w.write_table(pa.Table.from_arrays(list(map(list,zip(*chunk))),schema=schema))
    if pq.ParquetFile(out).metadata.num_rows!=seen: raise ValueError('Row count mismatch')
    return seen

def news_rows(file):
    with lzma.open(file,'rt',encoding='utf-8') as f: data=json.load(f)
    if isinstance(data,dict): data=list(data.values())
    for r in data:
        pub=r.get('date_publish','')
        if not valid(pub) or not r.get('url') or not r.get('title'): continue
        # Only the explicitly mentioned ticker candidates, never price or other forward-looking labels.
        keep={k:r.get(k) for k in ['date_publish','title','url','news_outlet','mentioned_companies']}
        yield (r['url'],pub,keep)

def facts_rows(z,members):
    for member in members:
        src=json.loads(z.read(member))
        cik=src.get('cik')
        for ns,tags in src['facts'].items():
            for tag,desc in tags.items():
                for unit,vals in desc['units'].items():
                    for val in vals:
                        filed=val.get('filed')
                        if valid(filed):
                            k=':'.join(map(str,[cik,val.get('accn'),ns,tag,unit,val.get('start'),val.get('end')]))
                            yield k,filed,dict(val,cik=cik,namespace=ns,tag=tag,unit=unit,label=desc.get('label'))

def sec_table(z,m,out):
    import pyarrow as pa, pyarrow.parquet as pq
    csv.field_size_limit(30*1024*1024)
    with z.open(m) as r:
        inp=csv.reader(io.TextIOWrapper(r,encoding='utf-8-sig',errors='strict',newline=''),delimiter='\t',quoting=csv.QUOTE_NONE)
        fields=next(inp)
        if len(set(fields))!=len(fields): raise ValueError(f'duplicate headers: {m}')
        schema=pa.schema([(c,pa.string()) for c in fields])
        chunk=[]; rows=0
        with pq.ParquetWriter(out,schema,compression='zstd') as w:
            for line in inp:
                if len(line)!=len(fields): raise ValueError(f'{m}: malformed row {rows+1}: {len(line)} fields instead of {len(fields)}')
                chunk.append(line);rows+=1
                if len(chunk)==10000:
                    w.write_table(pa.Table.from_arrays(list(map(list,zip(*chunk))),schema=schema));chunk.clear()
            if chunk:w.write_table(pa.Table.from_arrays(list(map(list,zip(*chunk))),schema=schema))
        if pq.ParquetFile(out).metadata.num_rows!=rows: raise ValueError('Row count mismatch')
        return rows

def main():
    p=argparse.ArgumentParser();p.add_argument('source',choices=['news','formd','holdings','notes','companyfacts','rega'])
    p.add_argument('--out',type=Path,default=Path('out'));p.add_argument('--list',action='store_true');p.add_argument('--select');p.add_argument('--emit',choices=['data','manifest'],default='data');p.add_argument('--drive-path');a=p.parse_args()
    urls=archives(a.source)
    if a.list: print('\n'.join(urls));return
    if a.select:
        urls=[u for u in urls if PurePosixPath(urlparse(u).path).name==a.select]
        if not urls: raise ValueError('Selected file absent from source.')
    a.out.mkdir(parents=True,exist_ok=True); succeeded=[]; failed=[]
    for i,url in enumerate(urls):
        name=PurePosixPath(urlparse(url).path).name
        with tempfile.TemporaryDirectory(dir=a.out) as stage:
            root=Path(stage); payload=root/'source.bin'; counts={}; pairs=[]
            try:
                sha=get(url,payload)
                if a.drive_path:
                    target=f'{a.drive_path}/{a.source}/{name}/{sha}'
                    receipt=subprocess.run(['rclone','cat',target+'/_complete.json','--retries','1','--log-level','ERROR'],capture_output=True)
                    if receipt.returncode==0:
                        prior=json.loads(receipt.stdout)
                        if prior.get('sha256')==sha and prior.get('url')==url and prior.get('files'):
                            succeeded.append(prior); print(f'{a.source} {i+1}/{len(urls)} {name}: already staged',flush=True)
                            (a.out/'manifest.json').write_text(json.dumps({'source':a.source,'expected':len(urls),'success':succeeded,'failed':failed,'outputs':a.emit},indent=2))
                            continue
                if a.source=='news':
                    final=f'{name}.parquet'; counts['news']=write_json_rows(news_rows(payload),root/final);pairs.append(final)
                else:
                    with zipfile.ZipFile(payload) as z:
                        if a.source=='companyfacts':
                            members=[m for m in z.namelist() if re.search(r'CIK\d+\.json$',m,re.I)]
                            if len(members)<1000: raise ValueError('CompanyFacts issuer coverage unexpectedly small')
                            for n in range(0,len(members),400):
                                part=f'{name}.{n//400:03d}.parquet';counts[part]=write_json_rows(facts_rows(z,members[n:n+400]),root/part)
                                if a.emit=='manifest': (root/part).unlink()
                                else: pairs.append(part)
                        else:
                            members=[m for m in z.namelist() if PurePosixPath(m).suffix.lower()=='.tsv']
                            if not members: raise ValueError('SEC archive has no TSV tables')
                            for j,m in enumerate(members):
                                part=f'{name}.{j:02d}.{PurePosixPath(m).stem}.parquet';counts[m]=sec_table(z,m,root/part)
                                if a.emit=='manifest': (root/part).unlink()
                                else: pairs.append(part)
                if a.drive_path and pairs:
                    target=f'{a.drive_path}/{a.source}/{name}/{sha}'
                    for f in pairs:
                        subprocess.run(['rclone','copyto',str(root/f),target+'/'+f,'--checksum','--retries','4','--log-level','ERROR'],check=True)
                    done=root/'_complete.json'
                    done.write_text(json.dumps({'url':url,'sha256':sha,'rows':counts,'files':pairs},indent=2))
                    subprocess.run(['rclone','copyto',str(done),target+'/_complete.json','--checksum','--retries','4','--log-level','ERROR'],check=True)
                else:
                    for f in pairs:
                        dest=a.out/f; (root/f).replace(dest)
                row={'url':url,'sha256':sha,'rows':counts,'processed_at':datetime.now(timezone.utc).isoformat()}
                succeeded.append(row); print(f'{a.source} {i+1}/{len(urls)} {name}: {sum(counts.values())} rows',flush=True)
            except Exception as err:
                failed.append({'url':url,'error':f'{type(err).__name__}: {err}'});print(f'{a.source} {name}: {type(err).__name__}: {err}',flush=True)
        (a.out/'manifest.json').write_text(json.dumps({'source':a.source,'expected':len(urls),'success':succeeded,'failed':failed,'outputs':a.emit},indent=2))
    if failed: raise SystemExit(2)

if __name__=='__main__': main()
