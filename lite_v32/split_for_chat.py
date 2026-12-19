"""Split a monthly Lite CSV into upload-sized private CSVs without losing rows."""
import argparse,csv,io
from pathlib import Path
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('csv',type=Path);p.add_argument('out',type=Path);p.add_argument('--date')
p.add_argument('--cap',choices=('Nano','Micro','Small','Mid','Large','Mega','Unresolved'))
p.add_argument('--max-bytes',type=int,default=4400000);a=p.parse_args()
assert 1000<a.max_bytes<=5*1024**2
a.out.mkdir(exist_ok=True,parents=True);csv.field_size_limit(20_000_000)
def encode(row):
 b=io.StringIO(newline='');csv.writer(b).writerow(row);return b.getvalue().encode()
n=rows=0;f=None
try:
 with a.csv.open(encoding='utf-8',newline='') as s:
  r=csv.reader(s);header=next(r);h=encode(header);i=header.index('trade_date');j=header.index('market_cap_category')
  for row in r:
   if (a.date and row[i]!=a.date) or (a.cap and row[j]!=a.cap):continue
   k=encode(row)
   if len(k)+len(h)>a.max_bytes:raise ValueError(f'One row for {row[i]} exceeds requested max size. Increase limit or split its news separately.')
   if f is None or f.tell()+len(k)>a.max_bytes:
    if f is not None:f.close()
    n+=1;f=(a.out/f'{a.csv.stem}_{n:03}.csv').open('xb');f.write(h)
   f.write(k);rows+=1
finally:
 if f is not None:f.close()
print(f'{rows} rows in {n} files')
