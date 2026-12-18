#!/usr/bin/env python3
"""Draw repeatable, stratified trading dates without reading price columns."""
import argparse, collections, random
from pathlib import Path
import duckdb

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--parts',required=True,help='Quoted Parquet path or glob of market files')
p.add_argument('--seed',required=True,type=int)
p.add_argument('--out',required=True)
p.add_argument('--per-year',type=int,default=5)
p.add_argument('--last-year-count',type=int,default=3)
a=p.parse_args()
if min(a.per_year,a.last_year_count)<1:p.error('sample counts must be positive')
c=duckdb.connect()
dates=c.execute("SELECT DISTINCT try_cast(trade_date AS DATE) AS d FROM read_parquet(?,union_by_name=true) WHERE d is not null ORDER BY 1",[a.parts]).fetchall()
ys=collections.defaultdict(list)
for (d,) in dates:ys[d.year].append(d)
if not ys:raise ValueError('No valid trading dates')
r=random.Random(a.seed);out=[]
for y,ds in sorted(ys.items()):
    n=min(len(ds),a.last_year_count if y==max(ys) else a.per_year)
    for j in range(n):
        out.append(r.choice(ds[j*len(ds)//n:(j+1)*len(ds)//n]).isoformat())
Path(a.out).write_text('\n'.join(out)+'\n')
print(f'{len(out)} trading sessions, seed={a.seed}')
