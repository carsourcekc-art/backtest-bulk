"""Extract a compact model-friendly CSV; omit grading inputs by design."""
import argparse
from pathlib import Path
import duckdb

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('input',nargs='+',type=Path)
    p.add_argument('--date');p.add_argument('--from-date');p.add_argument('--through-date')
    p.add_argument('--sector',action='append',default=[]);p.add_argument('--cap',action='append',default=[])
    p.add_argument('--out',type=Path,required=True); a=p.parse_args()
    if not any([a.date,a.from_date,a.through_date,a.sector,a.cap]):p.error('Specify at least one filter to keep the CSV small.')
    if any(f.suffix!='.parquet' or len(f.stem.split('_'))<3 for f in a.input):p.error('Use the monthly Lite screening Parquets.')
    with duckdb.connect() as c:
        rel=c.read_parquet([str(f) for f in a.input]);rel.create_view('screen')
        assert {'events','market_cap_category','trade_date','ticker'}<=set(rel.columns)
        filters=[];values=[]
        for v,cond in ((a.date,'trade_date = ?::DATE'),(a.from_date,'trade_date >= ?::DATE'),(a.through_date,'trade_date <= ?::DATE')):
            if v:filters.append(cond);values.append(v)
        for col,group in (('sector',a.sector),('market_cap_category',a.cap)):
            if group:
                filters.append('lower('+col+') IN ('+','.join('lower(?)' for _ in group)+')')
                values+=group
        c.execute("COPY (SELECT * FROM screen WHERE "+' AND '.join(filters)+" ORDER BY trade_date,ticker) TO ? (HEADER true,FORMAT CSV)",values+[str(a.out)])
    print(a.out.stat().st_size,'bytes')
if __name__=='__main__':main()
