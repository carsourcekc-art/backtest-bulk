"""Extract a compact model-friendly CSV; omit grading inputs by design."""
import argparse,csv,io,os,tempfile
from pathlib import Path
import duckdb

def split_csv(source,dest,max_bytes):
    def encoded(row):
        buf=io.StringIO(newline='')
        csv.writer(buf,lineterminator='\n').writerow(row)
        return buf.getvalue().encode('utf-8')
    if source.stat().st_size<=max_bytes:
        source.replace(dest)
        return [dest]
    result=[]
    csv.field_size_limit(max(csv.field_size_limit(),max_bytes))
    with tempfile.TemporaryDirectory(prefix=dest.stem+'_',dir=dest.parent) as temp,source.open(encoding='utf-8',newline='') as inp:
        logical=csv.reader(inp);head=encoded(next(logical))
        part=None
        try:
            for row in logical:
                data=encoded(row)
                if len(head)+len(data)>max_bytes:raise ValueError('A single stock-date row exceeds the CSV limit; narrow the extraction or use Parquet.')
                if part is None or part.tell()+len(data)>max_bytes:
                    if part:part.close()
                    leaf=dest.stem+f'.part{len(result)+1:03d}'+dest.suffix
                    result.append(dest.parent/leaf)
                    part=(Path(temp)/leaf).open('wb');part.write(head)
                part.write(data)
        finally:
            if part:part.close()
        for f in result:(Path(temp)/f.name).replace(f)
    source.unlink()
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('input',nargs='+',type=Path)
    p.add_argument('--date');p.add_argument('--from-date');p.add_argument('--through-date')
    p.add_argument('--sector',action='append',default=[]);p.add_argument('--cap',action='append',default=[])
    p.add_argument('--out',type=Path,required=True);p.add_argument('--max-mib',type=float,help='Split on row boundaries if a CSV would exceed this MiB limit'); a=p.parse_args()
    if not any([a.date,a.from_date,a.through_date,a.sector,a.cap]):p.error('Specify at least one filter to keep the CSV small.')
    if any(f.suffix!='.parquet' or len(f.stem.split('_'))<3 for f in a.input):p.error('Use the monthly Lite screening Parquets.')
    if a.max_mib is not None and a.max_mib<=0:p.error('--max-mib must be positive')
    a.out.parent.mkdir(parents=True,exist_ok=True)
    fd,temp=tempfile.mkstemp(dir=a.out.parent,prefix=a.out.stem,suffix='.csv.tmp');os.close(fd)
    tmp=Path(temp)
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
        c.execute("COPY (SELECT * FROM screen WHERE "+' AND '.join(filters)+" ORDER BY trade_date,ticker) TO ? (HEADER true,FORMAT CSV)",values+[str(tmp)])
    if a.max_mib is None:tmp.replace(a.out); files=[a.out]
    else:files=split_csv(tmp,a.out,int(a.max_mib*1024*1024))
    for f in files:print(f.name,f.stat().st_size,'bytes')
if __name__=='__main__':main()
