"""Emit only allowlisted SEC FTD settlement fields, never point-in-time availability."""
import argparse,datetime as dt,hashlib,io,json,re,sys,tempfile,zipfile
from pathlib import Path
from urllib.parse import urlparse
import pyarrow as pa,pyarrow.parquet as pq
from bulk import SEC,Links,get
INDEX=SEC+'fails-deliver-data'
START,END=dt.date(2020,5,20),dt.date(2026,5,19)
N=re.compile(r'cnsfails(20[0-9]{2})(0[1-9]|1[0-2])([ab])(?:_[0-9]+)?\.zip',re.I)
SYMBOL=re.compile(r'[A-Z0-9][A-Z0-9 ._/-]{0,15}\Z')
CUSIP=re.compile(r'[0-9A-Z*@#]{9}\Z')
from decimal import Decimal,InvalidOperation
SCHEMA=pa.schema([('settlement_date',pa.date32()),('cusip',pa.string()),('reported_symbol',pa.string()),('fail_balance_shares',pa.int64()),('sec_reported_price',pa.decimal128(16,6)),('archive_period',pa.string())])

def build(year,out,sources=None):
    lo,hi=max(START,dt.date(year,1,1)),min(END,dt.date(year,12,31))
    plans={}
    for m in range(1,13):
      for half in 'ab':
        a=dt.date(year,m,1 if half=='a' else 16)
        b=dt.date(year,m,15) if half=='a' else (dt.date(year+1,1,1) if m==12 else dt.date(year,m+1,1))-dt.timedelta(days=1)
        if a<=hi and b>=lo:plans[(f'{year}{m:02d}{half}')]=(a,b)
    if sources:
      links={''.join(N.fullmatch(x.name).groups()).lower():x for x in sources}
    else:
      p=Links();p.feed(get(INDEX).decode()); links={}
      for u in p.urls:
        if urlparse(u).hostname!='www.sec.gov':continue
        n=Path(urlparse(u).path).name; m=N.fullmatch(n)
        if m and ''.join(m.groups()).lower() in plans:
          key=''.join(m.groups()).lower()
          if key in links and links[key]!=u:raise ValueError('Duplicate archive mapping')
          links[key]=u
      if set(links)!=set(plans):raise ValueError('Incomplete official half-month archive plan')
    if not links or not set(links)<=set(plans):raise ValueError('Invalid source coverage')
    out.mkdir(parents=True,exist_ok=False)
    fp=out/f'SEC_FTD_Settlements_{year}.parquet'
    receipts=[]
    with pq.ParquetWriter(fp,SCHEMA,compression='zstd') as w,tempfile.TemporaryDirectory() as tmp:
      for period,u in sorted(links.items()):
        p=u if isinstance(u,Path) else Path(tmp)/f'{period}.zip'
        if isinstance(u,Path):
          with p.open('rb') as f:sha=hashlib.file_digest(f,'sha256').hexdigest()
        else:sha=get(u,p)
        st=dict(archive_period=period,sha256=sha,rows=0,outside_window=0,invalid=0,duplicates=0,conflicting=0,accepted=0)
        values={}; conflict=set()
        with zipfile.ZipFile(p) as z:
          names=[]
          for entry in z.infolist():
            if entry.is_dir():continue
            if not re.fullmatch(r'cnsfails[0-9]{6}[ab](?:_[0-9]+)?(?:\.(?:txt|csv))?',Path(entry.filename).name,re.I):continue
            with z.open(entry) as probe:
              first=probe.readline(512).decode('utf-8-sig').strip()
              if first.upper().replace(' ','').startswith('SETTLEMENTDATE|CUSIP|SYMBOL|'):
                names.append(entry.filename)
          if len(names)!=1:raise ValueError(f'Unexpected SEC archive data member for {period}')
          with z.open(names[0]) as f:
            hdr=next(f).decode('utf-8-sig').strip().split('|')
            if [x.strip().upper() for x in hdr]!=['SETTLEMENT DATE','CUSIP','SYMBOL','QUANTITY (FAILS)','DESCRIPTION','PRICE']:
                raise ValueError('Unexpected SEC FTD fields')
            for raw in f:
              st['rows']+=1
              try:
                ds,cusip,sym,count,_,price=raw.decode('latin-1').strip('\r\n').split('|')
                d=dt.datetime.strptime(ds,'%Y%m%d').date()
                if not (lo<=d<=hi):st['outside_window']+=1;continue
                if not(plans[period][0]<=d<=plans[period][1]):raise ValueError()
                cusip=cusip.strip().upper(); sym=sym.strip().upper()
                if not CUSIP.fullmatch(cusip) or cusip=='000000000' or not count.strip().isdigit():raise ValueError()
                qty=int(count)
                if qty>=2**63:raise ValueError()
                sym=sym if SYMBOL.fullmatch(sym) else None
                if price.strip() in ('','.','-','NA','N/A'): amt=None
                else:
                  amt=Decimal(price.strip())
                  if not amt.is_finite() or amt<0 or amt>=10**10 or amt!=amt.quantize(Decimal('0.000001')):raise ValueError()
              except (ValueError,InvalidOperation):
                st['invalid']+=1;continue
              key=(d,cusip); v=(sym,qty,amt)
              if key in conflict:st['conflicting']+=1;continue
              if key in values:
                if values[key]==v:st['duplicates']+=1
                else:conflict.add(key);del values[key];st['conflicting']+=2
              else:values[key]=v
        rows=[dict(settlement_date=k[0],cusip=k[1],reported_symbol=v[0],fail_balance_shares=v[1],sec_reported_price=v[2],archive_period=period) for k,v in sorted(values.items())]
        st['accepted']=len(rows)
        if st['rows']!=sum(st[x] for x in ('outside_window','invalid','duplicates','conflicting','accepted')):raise ValueError('Source disposition mismatch')
        if rows:w.write_table(pa.Table.from_pylist(rows,schema=SCHEMA))
        receipts.append(st);print(period,st['accepted'],flush=True)
        if not isinstance(u,Path):p.unlink()
    total=sum(x['accepted'] for x in receipts)
    pf=pq.ParquetFile(fp)
    if total==0 or pf.metadata.num_rows!=total or pf.schema_arrow!=SCHEMA:raise ValueError('Output validation failed')
    with fp.open('rb') as f:sha=hashlib.file_digest(f,'sha256').hexdigest()
    manifest=dict(status='TEST_ONLY' if sources else 'PASS',source=INDEX,year=year,rows=total,
                  publication_date=None,point_in_time_eligible=False,
                  rule='Settlement date is not public release date. Not short interest or a daily flow.',
                  artifacts=[dict(file=fp.name,rows=total,bytes=fp.stat().st_size,sha256=sha)],periods=receipts)
    (out/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('year',type=int,choices=range(2020,2027)); p.add_argument('--out',type=Path,required=True);p.add_argument('--archives',nargs='+',type=Path)
    a=p.parse_args();build(a.year,a.out,a.archives)
