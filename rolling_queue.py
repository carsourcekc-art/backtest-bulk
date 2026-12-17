"""Download normalize and package one independent SEC batch."""
import datetime, hashlib, json, os, re, sys, tarfile, tempfile, zipfile
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse
import bulk

SOURCE={'bdc':'bdc-data-sets','ncen':'form-n-cen-data-sets','nport':'form-n-port-data-sets'}
kind,lo,hi=sys.argv[1:]
lo,hi=int(lo),int(hi)
p=bulk.Links();p.feed(bulk.get(bulk.SEC+SOURCE[kind]).decode())
urls=[]
for u in p.urls:
 n=PurePosixPath(urlparse(u).path).name
 m=re.search(r'20\d\d',n)
 if not m or not lo<=int(m.group())<=hi or urlparse(u).hostname!='www.sec.gov':continue
 if re.search(r'2020q1|2026q[34]|2026_(?:0[6-9]|1[0-2])',n):continue
 urls.append(u)
urls=sorted(set(urls))
if not urls: raise RuntimeError('Official listing returned no applicable archives')
o=Path('out');o.mkdir(exist_ok=True)
rows={};errors={};kept=0
for i,u in enumerate(urls):
 name=PurePosixPath(urlparse(u).path).name
 try:
  with tempfile.TemporaryDirectory() as d:
   path=Path(d)/'source.zip';sha=bulk.get(u,path)
   with zipfile.ZipFile(path) as z:
    counts={}; store={}
    for n in z.namelist():
     s=PurePosixPath(n).stem.upper()
     if PurePosixPath(n).suffix.lower() not in {'.tsv','.txt'}:continue
     # Retain succinct normalized tables. Large holdings are parsed and counted separately;
     # without private Drive they are not marked as persisted.
     f=Path(d)/('normalized_'+str(len(counts))+'.parquet')
     if s in {'README','DATA_DICTIONARY'}:continue
     try: counts[s]=bulk.sec_table(z,n,f)
     except (ValueError,UnicodeDecodeError) as e: errors[f'{name}:{s}']=str(e);continue
     if f.stat().st_size+kept<=20_000_000:
      dest=o/(name+'.'+s+'.parquet'); f.replace(dest);kept+=dest.stat().st_size;store[s]=dest.name
   if not counts:raise RuntimeError('archive contains no decoded tables')
   rows[name]={'url':u,'archive_sha256':sha,'rows':counts,'persisted':store}
  print(f'{kind} {i+1}/{len(urls)} {name}, {sum(counts.values())} decoded rows, retained {len(store)}/{len(counts)} tables',flush=True)
 except Exception as e:
  errors[name]=f'{type(e).__name__}: {e}'; print(errors[name],flush=True)
 (o/'manifest.json').write_text(json.dumps({'source':kind,'expected':len(urls),'archives':rows,'errors':errors,'retained_bytes':kept},indent=2))
if errors:sys.exit(2)
