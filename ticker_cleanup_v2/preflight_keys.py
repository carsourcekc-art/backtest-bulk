import sys,pathlib,csv,gzip,collections
import pyarrow.parquet as pq
root=pathlib.Path(sys.argv[1]);m=root.parent;keys={};
for p in sorted(root.iterdir()):
 if p.suffix=='.parquet':
  f=pq.ParquetFile(p);t=pq.read_table(p,columns=['ticker','trade_date']);v=list(zip(t['ticker'].to_pylist(),map(lambda d:str(d)[:10],t['trade_date'].to_pylist())))
 elif p.suffix in ('.csv','.gz'):
  with p.open('rb') as f:magic=f.read(2)
  f=gzip.open(p,'rt',encoding='utf-8-sig',newline='') if magic==b'\x1f\x8b' else p.open(encoding='utf-8-sig',newline='')
  with f:v=[(r['ticker'],r['trade_date'][:10]) for r in csv.DictReader(f)]
 else:continue
 assert len(v)==len(set(v)),p
 edition=p.name.split('_',1)[0];s=keys.setdefault(edition,set());assert not s.intersection(v),p;s.update(v)
assert keys['full']==keys['lite']==keys['csv'],{k:len(v) for k,v in keys.items()};print('Native key equality',len(keys['full']))
