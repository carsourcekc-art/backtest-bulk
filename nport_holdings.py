"""SEC public Form N-PORT partial long equity holdings by fund series and CUSIP."""
import argparse,datetime as dt,hashlib,json,os,re,shutil,tempfile,zipfile
from pathlib import Path
from urllib.parse import urlparse
import duckdb
from bulk import Links,get,SEC
from ownership_batch import q,goodcusip
START,END=dt.date(2020,5,20),dt.date(2026,5,19)
INDEX=SEC+'form-n-port-data-sets'
TABLES=('SUBMISSION','FUND_REPORTED_INFO','FUND_REPORTED_HOLDING')
def plan(year):
    parser=Links();parser.feed(get(INDEX).decode())
    needed={(y,k) for y in (year-1,year) if y>=2019 for k in range(1,5)
            if (y<year or dt.date(y,3*k-2,1)<=END) and (y>2019 or k==4)}
    found={}
    for url in parser.urls:
        m=re.search(r'/(\d{4})q([1-4])_nport\.zip$',url,re.I)
        if not m or urlparse(url).hostname!='www.sec.gov':continue
        k=tuple(map(int,m.groups()))
        if k in needed:
            if k in found and found[k]!=url:raise ValueError(f'duplicate archive {k}')
            found[k]=url
    if needed!=set(found):raise ValueError(f'SEC archive index gaps: {needed-set(found)}')
    return [found[x] for x in sorted(found)]
def reader(p):
    return f"""read_csv({q(p)}, delim='\t', header=true, all_varchar=true, quote='"', escape='"', strict_mode=true, ignore_errors=false, max_line_size=16777216)"""
def extract(c,zpath,scratch,lo,hi):
    with tempfile.TemporaryDirectory(dir=scratch) as td,zipfile.ZipFile(zpath) as z:
        paths={}
        for table in TABLES:
            matching=[x for x in z.namelist() if Path(x).name.upper()==table+'.TSV']
            if len(matching)!=1:raise ValueError(f'{zpath.name}: missing or duplicate {table}')
            paths[table]=Path(td)/(table+'.tsv')
            with z.open(matching[0]) as a,paths[table].open('wb') as b:shutil.copyfileobj(a,b)
        s,f,h=(reader(paths[k]) for k in TABLES)
        c.execute(f"""CREATE OR REPLACE TEMP TABLE this_filing AS WITH j AS (
          SELECT DISTINCT s.accession_number acc,upper(trim(f.series_id)) series_id,
            coalesce(try_strptime(s.filing_date,'%d-%b-%Y')::date,try_cast(s.filing_date as date)) visible_date,
            coalesce(try_strptime(s.report_date,'%d-%b-%Y')::date,try_cast(s.report_date as date)) report_date,
            upper(trim(s.sub_type)) form
          FROM {s} s JOIN {f} f USING(accession_number)
          WHERE upper(trim(s.sub_type)) IN ('NPORT-P','NPORT-P/A')
            AND regexp_matches(upper(trim(f.series_id)),'^S[0-9]{{9}}$')
          ) SELECT * FROM j WHERE report_date<=visible_date AND visible_date BETWEEN DATE {q(lo)} AND DATE {q(hi)}
          AND report_date>=DATE {q(lo)}-200 QUALIFY count(*) OVER(PARTITION BY acc)=1""")
        c.execute(f"""CREATE OR REPLACE TEMP TABLE this_positions AS WITH r AS (
          SELECT DISTINCT f.acc,h.holding_id,upper(trim(issuer_cusip)) cusip,
            try_cast(balance AS DECIMAL(30,6)) shares,
            CASE WHEN upper(trim(currency_code))='USD' THEN try_cast(currency_value as DECIMAL(30,4)) END value_usd,
            try_cast(percentage as DECIMAL(24,8)) pct_nav
          FROM {h} h JOIN this_filing f ON h.accession_number=f.acc
          WHERE regexp_matches(upper(trim(issuer_cusip)),'^[0-9A-Z*@#]{{8}}[0-9]$')
            AND upper(trim(asset_cat)) IN ('EC','EP') AND upper(trim(unit))='NS'
            AND upper(trim(payoff_profile))='LONG'
          ), uq AS (SELECT * FROM r QUALIFY count(*) OVER(PARTITION BY acc,holding_id)=1)
          SELECT acc,cusip,sum(shares)::DECIMAL(34,6) shares,
            sum(value_usd)::DECIMAL(34,4) value_usd,count(value_usd)::integer usd_lots,
            CASE WHEN count(pct_nav)=count(*) THEN sum(pct_nav)::DECIMAL(30,8) END pct_nav,
            count(*)::integer lots
          FROM uq WHERE holding_id IS NOT NULL AND shares>0 AND (value_usd>=0 OR value_usd IS NULL)
          GROUP BY acc,cusip""")
        for table,new,key in [('filings','this_filing','acc'),('positions','this_positions','acc,cusip')]:
            if c.execute(f"SELECT count(*) FROM (SELECT * FROM {new} SEMI JOIN {table} USING({key}) EXCEPT SELECT * FROM {table})").fetchone()[0]:
                raise ValueError(f'{zpath.name}: inconsistent repeated {new} keys')
            c.execute(f"INSERT INTO {table} SELECT * FROM {new} ANTI JOIN {table} USING({key})")
        return {k:c.execute(f'SELECT count(*) FROM this_{k}').fetchone()[0] for k in ('filing','positions')}
def finalize(c,year,out):
    import pyarrow as pa
    good=[x[0] for x in c.execute('SELECT DISTINCT cusip FROM positions').fetchall() if goodcusip(x[0])]
    c.register('allowed',pa.table({'cusip':pa.array(good,type=pa.string())}))
    # Conflicting same-day filings have unknown ordering; suppress the affected series-date
    # until its next unambiguous public filing. Orphan amendments lack an observed root.
    c.execute("""CREATE TEMP TABLE changes AS WITH fund_day AS (
       SELECT series_id,report_date,visible_date,
         CASE WHEN count(*)=1 THEN min(acc) END acc,
         count(*) FILTER(WHERE form='NPORT-P') roots
       FROM filings GROUP BY 1,2,3
     ), sequence AS (
       SELECT *,lead(visible_date) OVER w expires,
         sum(roots) OVER w seen_roots
       FROM fund_day WINDOW w AS(PARTITION BY series_id,report_date ORDER BY visible_date)
     ), events AS (
       SELECT report_date,visible_date,cusip,1 funds,shares,coalesce(value_usd,0) usd,usd_lots,lots,
         coalesce(pct_nav,0) wt, (pct_nav IS NOT NULL)::integer funds_with_nav_weight
       FROM sequence JOIN positions USING(acc) JOIN allowed USING(cusip) WHERE seen_roots>0
       UNION ALL
       SELECT report_date,expires,cusip,-1,-shares,-coalesce(value_usd,0),-usd_lots,-lots,
         -coalesce(pct_nav,0),-(pct_nav IS NOT NULL)::integer
       FROM sequence JOIN positions USING(acc) JOIN allowed USING(cusip) WHERE seen_roots>0 AND expires IS NOT NULL
     ), day AS (
       SELECT report_date,visible_date,cusip,sum(funds) funds,sum(shares) shares,sum(usd) usd,
          sum(usd_lots) usd_lots,sum(lots) lots,sum(wt) wt,sum(funds_with_nav_weight) funds_with_nav_weight
       FROM events GROUP BY 1,2,3
     ), snapshots AS (
       SELECT report_date,visible_date,cusip,sum(funds) OVER w reported_fund_series,
         sum(shares) OVER w reported_shares,sum(usd) OVER w usd,sum(usd_lots) OVER w usd_lots,
         sum(lots) OVER w reported_lots,sum(wt) OVER w wt,sum(funds_with_nav_weight) OVER w nav_funds
       FROM day WINDOW w AS(PARTITION BY report_date,cusip ORDER BY visible_date)
     ) SELECT report_date,visible_date,cusip,reported_fund_series::integer reported_fund_series,
         reported_shares::DECIMAL(34,6) reported_shares,
         (CASE WHEN usd_lots>0 THEN usd END)::DECIMAL(34,4) reported_value_usd_partial,
         usd_lots::integer reported_usd_lots,reported_lots::integer reported_lots,
         nav_funds::integer reported_funds_with_nav_weight,
         (CASE WHEN nav_funds>0 THEN wt/nav_funds END)::DECIMAL(20,8) mean_reported_fund_weight_pct
       FROM snapshots""")
    lo=max(START,dt.date(year,1,1)); hi=min(END,dt.date(year,12,31))
    c.execute(f"""CREATE TEMP TABLE published AS
      SELECT *,false prior_carry_in FROM changes WHERE visible_date BETWEEN DATE {q(lo)} AND DATE {q(hi)}
      UNION ALL SELECT *,true FROM changes WHERE visible_date<DATE {q(lo)} AND report_date>=DATE {q(lo)}-200
      QUALIFY row_number() OVER(PARTITION BY report_date,cusip ORDER BY visible_date DESC)=1""")
    n,bad,nd=c.execute("""SELECT count(*),count(*) FILTER(WHERE reported_fund_series<0 OR reported_shares<0 OR
    reported_usd_lots<0 OR reported_lots<reported_usd_lots OR reported_value_usd_partial<0 OR report_date>visible_date),
    count(DISTINCT (report_date,visible_date,cusip)) FROM published""").fetchone()
    if not n or bad or n!=nd:raise ValueError(f'invalid snapshots: {n,bad,nd}')
    parts=1
    while True:
        paths=[]
        for k in range(parts):
            d=out/f'NPORT_Reported_Fund_Equity_Year{year}_part{k+1:02d}.parquet'
            c.execute(f"""COPY (SELECT * FROM published WHERE hash(cusip)%{parts}={k} ORDER BY cusip,report_date,visible_date)
                TO {q(d)} (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 32768)""")
            paths.append(d)
        if max(d.stat().st_size for d in paths)<=25*1024*1024:break
        for x in paths:x.unlink()
        parts*=2
    files=[]
    for d in paths:
        with d.open('rb') as f:sha=hashlib.file_digest(f,'sha256').hexdigest()
        files.append(dict(file=d.name,rows=c.execute(f'SELECT count(*) FROM read_parquet({q(d)})').fetchone()[0],bytes=d.stat().st_size,sha256=sha))
    if sum(x['rows'] for x in files)!=n:raise ValueError('mismatched publication totals')
    return dict(rows=n,files=files)
def main():
    p=argparse.ArgumentParser();p.add_argument('year',type=int);p.add_argument('--archives',type=Path,nargs='+');p.add_argument('--out',required=True,type=Path);p.add_argument('--scratch',type=Path);a=p.parse_args()
    y=a.year
    if not 2020<=y<=2026:raise ValueError(y)
    a.out.mkdir(parents=True,exist_ok=True)
    lo=dt.date(y-1,10 if y==2020 else 1,1); hi=min(dt.date(y,12,31),END)
    archives=a.archives or plan(y); receipts=[]
    with tempfile.TemporaryDirectory(dir=a.scratch) as tmp,duckdb.connect(str(Path(tmp)/'stage.duckdb'),config={'threads':2,'memory_limit':'2200MB','preserve_insertion_order':False,'temp_directory':str(Path(tmp)/'spill')}) as c:
        c.execute("""CREATE TABLE filings(acc VARCHAR,series_id VARCHAR,visible_date DATE,report_date DATE,form VARCHAR);
        CREATE TABLE positions(acc VARCHAR,cusip VARCHAR,shares DECIMAL(34,6),value_usd DECIMAL(34,4),usd_lots INTEGER,pct_nav DECIMAL(30,8),lots INTEGER)""")
        for v in archives:
            z=v if a.archives else Path(tmp)/Path(urlparse(v).path).name
            if a.archives:
                with z.open('rb') as f:sha=hashlib.file_digest(f,'sha256').hexdigest()
            else:sha=get(v,z)
            meta=extract(c,z,tmp,lo,hi)
            receipts.append(dict(origin=str(v),sha256=sha,**meta));print(z.name,meta,flush=True)
            if not a.archives:z.unlink()
        final=finalize(c,y,a.out)
    (a.out/'NPORT_Holdings_Receipt.json').write_text(json.dumps(dict(status='TEST_ONLY' if a.archives else 'PASS',year=y,source=INDEX,input=receipts,
        availability='Official public NPORT-P and NPORT-P/A filing dates; screen strictly after visible_date. Source scope only, distinct funds are EDGAR series IDs, not managers. Long equity share positions only (EC/EP, NS), excludes derivatives and short balances. USD amount excludes non-USD or missing amounts. Mean fund weight is the as-reported average among contributing series with complete weight on this CUSIP. Not issuer ownership or representative of all funds. Do not sum annual carry and original copies.',
        **final),indent=2))
if __name__=='__main__':main()
