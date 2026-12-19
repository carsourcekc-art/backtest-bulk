"""Aggregate type-validated private build receipts into field coverage and file audits."""
import argparse,csv,json
from collections import defaultdict
from pathlib import Path

def save(p,header,rows):
    tmp=p.with_suffix('.tmp')
    with tmp.open('w',newline='') as f:
        w=csv.writer(f);w.writerow(header);w.writerows(rows)
    tmp.replace(p)
def pct(n,d):return round(100*n/d,6) if d else None
def run(out,receipts,months,expected_rows,delivery=None):
    out.mkdir(parents=True,exist_ok=True)
    c=defaultdict(lambda:[0,0,0]);files=[];schema=None;total=0;major=ordinary=0;csv_logical=csv_gzipped=0
    missing=[]
    for m in months:
        f=receipts/f'{m}.receipt.json'
        if not f.is_file():missing.append(m);continue
        r=json.loads(f.read_text());assert r['month']==m and len(r['files'])==6
        if schema is None:schema=r['columns']
        assert r['columns']==schema and list(r['columns'])==list(schema)
        total+=r['rows']
        if r.get('event_totals') is not None:
            major+=r['event_totals'][0];ordinary+=r['event_totals'][1]
        for before,after in zip(r['before'],r['after'],strict=True):
            category,qual,n=after[:3]
            assert list(before[:3])==list(after[:3])
            old=dict(zip(r['old_fields'],before[3:],strict=True))
            new=dict(zip(schema,after[3:],strict=True))
            for year,band,quality in [('ALL','ALL','ALL'),('ALL',category,'ALL'),('ALL',category,qual),(m[:4],'ALL','ALL'),(m[:4],category,'ALL'),(m[:4],category,qual)]:
                for field in schema:
                    q=c[(year,band,quality,field)]
                    q[0]+=n;q[1]+=old.get(field,0);q[2]+=new[field]
        for f in sorted(r['files'],key=lambda x:x['file']):
            rec={}
            if f['file'].endswith(('.csv','.csv.gz')):
                csv_logical+=f.get('logical_bytes',f['bytes']);csv_gzipped+=f['file'].endswith('.csv.gz')
            if delivery:
                ledger=delivery/(f['file']+'.json')
                if not ledger.is_file():raise RuntimeError('Missing Drive verification for '+f['file'])
                rec=json.loads(ledger.read_text())
                assert rec.get('sha256')==f['sha256'] and int(rec.get('bytes',rec.get('size',-1)))==f['bytes']
                assert rec.get('id') or rec.get('file_id')
            files.append((m,f['file'],f['rows'],f['bytes'],f['sha256'],rec.get('id',rec.get('file_id','')),rec.get('url',rec.get('display_url','')),f.get('logical_file',f['file']),f.get('logical_bytes',f['bytes']),f.get('logical_sha256',f['sha256'])))
    assert not missing and total==expected_rows,(missing,total,expected_rows)
    assert len(files)==6*len(months) and len({f[1] for f in files})==len(files)
    assert sum(f[2] for f in files)==2*total
    h=('year','market_cap_category','market_cap_quality','field','stock_dates','previous_populated','previous_coverage_pct','rebuilt_populated','rebuilt_coverage_pct','recovered','missing')
    def row(k,v):
        n,b,a=v
        assert 0<=b<=a<=n,(k,v)
        return (*k,n,b,pct(b,n),a,pct(a,n),a-b,n-a)
    save(out/'Coverage_By_Year_Cap_Quality.csv',h,(row(k,v) for k,v in sorted(c.items())))
    save(out/'Coverage_All_Fields.csv',h,(row(k,v) for k,v in sorted(c.items()) if k[:3]==('ALL','ALL','ALL')))
    save(out/'Monthly_File_Index.csv',('month','file','stock_dates','bytes','sha256','drive_id','private_url','logical_file','logical_bytes','logical_sha256'),files)
    ncap=c[('ALL','ALL','ALL','market_cap')][2]
    events=c[('ALL','ALL','ALL','events')][2]
    summary={'stock_dates':total,'calendar_months':len(months),'fields':len(schema),'csv_files':len(files)//2,'parquet_files':len(files)//2,'csv_bytes':sum(f[3] for f in files if f[1].endswith(('.csv','.csv.gz'))),'logical_csv_bytes':csv_logical,'gzip_csv_files':csv_gzipped,'parquet_bytes':sum(f[3] for f in files if f[1].endswith('.parquet')),'cap_rows':ncap,'cap_coverage_pct':pct(ncap,total),'stock_dates_with_events':events,'material_event_candidates':int(major),'ordinary_events':int(ordinary),'mean_coverage_pct':round(sum(c[('ALL','ALL','ALL',k)][2] for k in schema)*100/(total*len(schema)),6),'remote_verified':bool(delivery)}
    (out/'Build_Summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    return summary
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('out','receipts','pins','delivery'):p.add_argument('--'+k,type=Path,required=k!='delivery')
    a=p.parse_args()
    with a.pins.open(newline='') as f:
        pins=list(csv.DictReader(f))
    print(run(a.out,a.receipts,sorted({r['file'][:7] for r in pins}),sum(int(r['rows']) for r in pins),a.delivery))
if __name__=='__main__':main()
