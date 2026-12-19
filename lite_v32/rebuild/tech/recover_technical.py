from __future__ import annotations
"""Recover as-traded prices and benchmark-relative returns for one calendar month.

Only stock-date technical fields are emitted; no cap, grading or future signal columns.
Paths and credentials are external to this script.
"""
import argparse, datetime as dt, hashlib, json
from pathlib import Path
import duckdb

RAW="'raw','raw_unadjusted','unadjusted'"
FIELDS=['open','high','low','close','dollar_volume','avg_dollar_volume_prior_20','relative_strength_21d','relative_strength_63d']
def sha(p):
    with p.open('rb') as f: return hashlib.file_digest(f,'sha256').hexdigest()
def qs(v): return "'"+str(v).replace("'","''")+"'"

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('parts','splits','benchmark','out'):
        p.add_argument('--'+k,required=True,type=Path)
    p.add_argument('--month',required=True)
    a=p.parse_args()
    m=dt.date.fromisoformat(a.month.replace('_','-')+'-01')
    prior=m-dt.timedelta(days=110)
    next_m=(m.replace(day=28)+dt.timedelta(days=4)).replace(day=1)
    lo,hi=prior.strftime('%Y_%m'),m.strftime('%Y_%m')
    files=sorted(x for x in a.parts.glob('Year*.parquet') if lo<=x.stem[-7:]<=hi)
    expect=sum(json.loads(f.with_suffix('.json').read_text())['rows'] for f in files if f.stem.endswith(hi))
    assert expect and len(files)>0
    a.out.mkdir(parents=True,exist_ok=True)
    f=a.out/f'{hi}.parquet'
    j=f.with_suffix('.json')
    tmp=f.with_suffix('.part')
    input_hashes={x.name:json.loads(x.with_suffix('.json').read_text())['sha256'] for x in files}
    fingerprint={'projection_receipts':input_hashes,'splits':sha(a.splits),'benchmark':sha(a.benchmark),'code':sha(Path(__file__))}
    if j.exists() and f.exists():
        prior_receipt=json.loads(j.read_text())
        if prior_receipt['fingerprint']==fingerprint and prior_receipt['sha256']==sha(f):
            print('resume',hi,flush=True)
            return
    c=duckdb.connect(config={'threads':1,'memory_limit':'370MB','preserve_insertion_order':False,'temp_directory':str(a.out/f'spill_{hi}')})
    c.read_parquet([str(x) for x in files],union_by_name=True).create_view('src')
    c.read_parquet(str(a.splits)).create_view('defeatbeta')
    c.read_csv(str(a.benchmark),header=True).create_view('bench_raw')
    d0, d1, d2=map(qs,[prior,m,next_m])
    c.execute(f"""
    CREATE TEMP TABLE bench AS
    SELECT trade_date::date trade_date, close::double qqq, row_number() OVER (ORDER BY trade_date::date) n
    FROM bench_raw
    WHERE close>0 AND isfinite(close);
    CREATE TEMP TABLE base AS
    SELECT ticker,trade_date::date trade_date,price_basis,open::double op,high::double hi,low::double lo,close::double px,volume::double vol,
      nullif(trim(isin),'') isin,nullif(try_cast(sec_cik as bigint),0) cik
    FROM src WHERE trade_date>=DATE {d0} AND trade_date<DATE {d2};
    CREATE TEMP TABLE split_ref AS
    SELECT upper(trim(ticker)) ticker,trade_date::date trade_date,min(historical_close_basis::double) nominal_close,min(historical_price_split_factor::double) scale
    FROM defeatbeta WHERE trade_date>=DATE {d0} AND trade_date<DATE {d2}
    GROUP BY 1,2 HAVING count(DISTINCT (historical_close_basis,historical_price_split_factor))=1;
    CREATE TEMP TABLE priced AS
    WITH choices AS (
      SELECT b.*,q.n,q.qqq,
       CASE WHEN b.price_basis IN ({RAW}) THEN 1.0
       WHEN b.price_basis='split_adjusted' AND a.scale BETWEEN 0.000001 AND 100000 AND isfinite(a.nominal_close)
       AND a.nominal_close>0 AND NOT (a.nominal_close>10000000 AND coalesce(b.vol,0)=0) AND abs(a.nominal_close-b.px*a.scale)<=greatest(0.000001,abs(a.nominal_close)*0.000001)
       THEN a.scale END factor
      FROM base b LEFT JOIN split_ref a ON upper(trim(b.ticker))=a.ticker AND b.trade_date=a.trade_date
      LEFT JOIN bench q ON q.trade_date=b.trade_date
    )
    SELECT *,
      CASE WHEN px>0 AND isfinite(px) AND isfinite(px*factor) THEN px*factor END nominal_close,
      CASE WHEN abs(factor-1)<1e-9 AND vol>=0 AND isfinite(vol) AND px>0 AND isfinite(px*vol) THEN px*vol END cashvol
    FROM choices;
    CREATE TEMP TABLE relative AS
    SELECT p.ticker,p.trade_date,p.factor,p.nominal_close,p.cashvol,p.price_basis,
      CASE WHEN p.lo>0 AND p.op BETWEEN p.lo AND p.hi AND p.px BETWEEN p.lo AND p.hi
      AND isfinite(p.hi*p.factor) THEN p.op*p.factor END open,
      CASE WHEN p.lo>0 AND p.op BETWEEN p.lo AND p.hi AND p.px BETWEEN p.lo AND p.hi
      AND isfinite(p.hi*p.factor) THEN p.hi*p.factor END high,
      CASE WHEN p.lo>0 AND p.op BETWEEN p.lo AND p.hi AND p.px BETWEEN p.lo AND p.hi
      AND isfinite(p.hi*p.factor) THEN p.lo*p.factor END low,
      CASE WHEN p.n-lag(p.n,20) OVER w=20 AND count(p.cashvol) OVER wprev=20
        AND ((p.isin IS NOT NULL AND count(p.isin) OVER wcurrent=21 AND min(p.isin) OVER wcurrent=max(p.isin) OVER wcurrent)
          OR (p.cik IS NOT NULL AND count(p.cik) OVER wcurrent=21 AND min(p.cik) OVER wcurrent=max(p.cik) OVER wcurrent
          AND (min(p.isin) OVER wcurrent IS NOT DISTINCT FROM max(p.isin) OVER wcurrent)))
        THEN avg(p.cashvol) OVER wprev END adv20,
      {','.join(f'''CASE WHEN p.price_basis='split_adjusted'
       AND count(*) OVER w{n}={n+1} AND p.n-lag(p.n,{n}) OVER w={n}
       AND count(*) FILTER(WHERE p.price_basis='split_adjusted') OVER w{n}={n+1}
       AND ((p.isin IS NOT NULL AND count(p.isin) OVER w{n}={n+1} AND min(p.isin) OVER w{n}=max(p.isin) OVER w{n})
         OR (p.cik IS NOT NULL AND count(p.cik) OVER w{n}={n+1} AND min(p.cik) OVER w{n}=max(p.cik) OVER w{n}
         AND (min(p.isin) OVER w{n} IS NOT DISTINCT FROM max(p.isin) OVER w{n})))
       AND p.px>0 AND lag(p.px,{n}) OVER w>0 AND p.qqq>0 AND lag(p.qqq,{n}) OVER w>0
       THEN 100*(p.px * (lag(p.qqq,{n}) OVER w) / (p.qqq * (lag(p.px,{n}) OVER w)) - 1) END r{n}''' for n in (21,63))}
    FROM priced p WINDOW w AS (PARTITION BY p.ticker ORDER BY p.trade_date),
      wprev AS (w ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING),
      wcurrent AS (w ROWS BETWEEN 20 PRECEDING AND CURRENT ROW),
      w21 AS (w ROWS BETWEEN 21 PRECEDING AND CURRENT ROW),
      w63 AS (w ROWS BETWEEN 63 PRECEDING AND CURRENT ROW);
    CREATE TEMP VIEW target AS
    SELECT ticker,trade_date,open,high,low,nominal_close AS close,cashvol AS dollar_volume,adv20 AS avg_dollar_volume_prior_20,
      CASE WHEN isfinite(r21) THEN r21 END AS relative_strength_21d,
      CASE WHEN isfinite(r63) THEN r63 END AS relative_strength_63d
    FROM relative WHERE trade_date>=DATE {d1} AND trade_date<DATE {d2};
    """)
    assert c.execute("select count(*),count(distinct trade_date) from bench").fetchone()[0]==c.execute("select count(distinct trade_date) from bench").fetchone()[0]
    assert c.execute("SELECT count(*),count(DISTINCT (ticker,trade_date)) FROM target").fetchone()==(expect,expect)
    counts=c.execute('SELECT '+','.join('count("'+n+'")' for n in FIELDS)+' FROM target').fetchone()
    assert c.execute("select count(*) from target where low>high or open<low or open>high or (high is not null and close not between low and high) or dollar_volume<0") .fetchone()[0]==0
    factors=c.execute(f"""SELECT count(*) FILTER(WHERE factor=1),count(*) FILTER(WHERE factor<>1),
      count(*) FILTER(WHERE factor IS NULL) FROM relative WHERE trade_date>=DATE {d1} AND trade_date<DATE {d2}""").fetchone()
    c.execute(f"COPY (SELECT * FROM target ORDER BY ticker,trade_date) TO {qs(tmp)} (FORMAT parquet, COMPRESSION zstd)")
    assert c.execute(f"SELECT count(*) FROM read_parquet({qs(tmp)})").fetchone()[0]==expect
    tmp.replace(f)
    receipt={'month':hi,'rows':expect,'filled':dict(zip(FIELDS,counts)),
      'factor_comparison':dict(zip(('one','nonunit','unresolved'),factors)),'fingerprint':fingerprint,'sha256':sha(f)}
    jt=j.with_suffix('.json.part')
    jt.write_text(json.dumps(receipt,indent=2)+'\n')
    jt.replace(j)
    print(hi,expect,dict(zip(FIELDS,counts)),flush=True)

if __name__=='__main__':
    main()

