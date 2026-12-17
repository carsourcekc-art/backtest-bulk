import argparse,csv,datetime as dt,hashlib,html,io,json,os,re,time,unicodedata,urllib.request,zipfile
from collections import defaultdict
from pathlib import Path
BASE='https://www.sec.gov'
INDEX=BASE+'/enforcement-litigation/litigation-releases'
START,END=dt.date(2020,5,1),dt.date(2026,5,31)
LINK=re.compile(r'/enforcement-litigation/litigation-releases/lr-(\d{4,7})')
CORP=re.compile(r'\b(?:inc|incorporated|corp|corporation|ltd|limited|plc|llc|llp|ag|sa|nv|se|co|company)$')
TAGS=re.compile(r'<[^>]+>')
def plain(s): return ' '.join(html.unescape(TAGS.sub(' ',s)).split())
def norm(s): return ' '.join(re.findall(r'[a-z0-9]+',unicodedata.normalize('NFKD',s).lower()))
def get(url):
    if not url.startswith(BASE+'/'): raise ValueError('source host')
    for n in range(5):
        try:
            time.sleep(.65)
            with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':os.environ['SEC_USER_AGENT']}),timeout=45) as r:
                b=r.read(20_000_001)
                if not r.geturl().startswith(BASE+'/') or len(b)>20_000_000: raise ValueError('source host or size')
                return b
        except OSError:
            if n==4: raise
            time.sleep(2**n)
def parse(b,y):
    page=b.decode('utf8')
    tbody=re.findall(r'<tbody\b[^>]*>(.*?)</tbody>',page,re.S)
    if len(tbody)!=1: raise ValueError('index shape')
    rows=[]
    for row in re.findall(r'<tr\b[^>]*>(.*?)</tr>',tbody[0],re.S):
        dates=re.findall(r'<time\b[^>]*>(.*?)</time>',row,re.S)
        name=re.search(r"<div class=['\"]release-view__respondents['\"]>(.*?)</div>",row,re.S)
        rel=re.search(r'<span class="view-table_subfield_value">LR-(\d{4,7})(?:\s*[,<])',row)
        link=LINK.search(name[1]) if name else None
        if len(dates)!=1 or not link or not rel or rel[1]!=link[1]: raise ValueError('index row shape')
        ss=plain(dates[0]).replace('.','').replace('Sept ','Sep ')
        d=None
        for fmt in ('%b %d, %Y','%B %d, %Y'):
            try: d=dt.datetime.strptime(ss,fmt).date(); break
            except ValueError: pass
        if d is None or d.year!=y: raise ValueError('index date')
        refs=row.split('view-table_subfield_see_also',1)[1] if 'view-table_subfield_see_also' in row else ''
        kinds=' '.join(plain(s).lower() for s in re.findall(r'<a\b[^>]*>(.*?)</a>',refs,re.S))
        flags=tuple(int(bool(re.search(rx,kinds))) for rx in (r'\bcomplaint\b',r'\bsettlement\b',r'\bfinal judgment\b'))
        rows.append((int(rel[1]),d,BASE+link[0],plain(name[1]),flags))
    if not rows: raise ValueError('empty index page')
    return rows, bool(re.search(r'<a\b[^>]*\brel="next"',page))
def prior(y,raw_sources):
    lookup=defaultdict(dict)
    for yr in (y-1,y):
        for q in range(1,5):
            if yr==y and dt.date(yr,3*q-2,1)>END: break
            u=f'{BASE}/Archives/edgar/full-index/{yr}/QTR{q}/master.zip'
            b=get(u); raw_sources.append((u,hashlib.sha256(b).hexdigest()))
            with zipfile.ZipFile(io.BytesIO(b)) as z,z.open('master.idx') as f:
                for line in f:
                    parts=line.decode('latin1').rstrip().split('|')
                    if len(parts)!=5 or parts[2] not in {'10-K','20-F','40-F','10-Q'} or not re.fullmatch(r'[1-9]\d{0,9}',parts[0]): continue
                    n=norm(parts[1])
                    if not CORP.search(n): continue
                    d=dt.date.fromisoformat(parts[3])
                    lookup[n].setdefault(int(parts[0]),[]).append(d)
    return lookup
def match(name,d,lookup):
    m={}
    for n in {norm(s) for s in re.split(r';',name)}:
        if not CORP.search(n): continue
        hit={c:max(q) for c,ds in lookup.get(n,{}).items() if (q:=[v for v in ds if 0<(d-v).days<=550])}
        if len(hit)==1: m.update(hit)
    return sorted(m.items())
def main():
    ap=argparse.ArgumentParser();ap.add_argument('year',type=int);ap.add_argument('--out',default='result');a=ap.parse_args()
    y=a.year; rows={}; src=[]
    for p in range(10):
        u=f'{INDEX}?month=All&page={p}&year={y}'
        b=get(u); src.append((u,hashlib.sha256(b).hexdigest()))
        arr,nxt=parse(b,y)
        for k,d,l,n,f in arr:
            if k in rows: raise ValueError('duplicate release listing')
            rows[k]=(d,l,n,f)
        if not nxt: break
    else: raise ValueError('pagination bound')
    itr=prior(y,src)
    out=Path(a.out); out.mkdir(exist_ok=True)
    fpath=out/'release_index.csv'
    fn=['release_no','index_publication_date','release_url','index_links_complaint_snapshot','index_links_settlement_snapshot','index_links_final_judgment_snapshot','issuer_cik','issuer_identity_prior_filing_date']
    ctr=defaultdict(int)
    with fpath.open('w',newline='') as f:
        w=csv.writer(f); w.writerow(fn)
        for k,(d,l,n,flags) in sorted(rows.items()):
            if not START<=d<=END: continue
            ctr['release_count']+=1
            hits=match(n,d,itr)
            ctr['matched_release_count']+=bool(hits);ctr['issuer_links']+=len(hits)
            for cik,fd in hits or [('', '')]:
                w.writerow((k,d,l,*flags,cik,fd))
    if not ctr['release_count']: raise ValueError('no releases')
    receipt={'year':y,'listed':len(rows),**ctr,'sources':src,'sha256':hashlib.sha256(fpath.read_bytes()).hexdigest(),'timing':'SEC listing publication DATE only; availability no earlier than next market session. Document link flags are current archive snapshot only, not dated legal outcomes; never use as publication-time features. Complaint, settlement and judgment dates are not assumed or imputed. Issuer evidence confirms an exact corporate case-caption identity, not type or outcome of a case against that issuer.'}
    (out/'receipt.json').write_text(json.dumps(receipt,indent=2))
if __name__=='__main__': main()
