from __future__ import annotations
"""Build a split-normalized outstanding-share growth overlay from dated corroborated disclosures."""
import argparse,hashlib,json
from pathlib import Path
import duckdb
def sha(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def q(x):return "'"+str(x).replace("'","''")+"'"
def write(p,x):
    t=p.with_suffix('.tmp');t.write_text(json.dumps(x,indent=2)+'\n');t.replace(p)
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ('parts','shares','out'): p.add_argument('--'+k,type=Path,required=True)
    p.add_argument('--month',action='append')
    a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
    parts=sorted(a.parts.glob('Year*.parquet'))
    assert parts
    receipt_source={x.name:json.loads(x.with_suffix('.json').read_text())['sha256'] for x in parts}
    version={'shares_sha256':sha(a.shares),'script_sha256':sha(Path(__file__)),'parts':receipt_source}
    c=duckdb.connect(config={'threads':1,'memory_limit':'320MB','preserve_insertion_order':False,'temp_directory':str(a.out/'spill')})
    c.read_parquet([str(x) for x in parts],union_by_name=True).create_view('base')
    c.read_parquet(str(a.shares)).create_view('source')
    c.execute("""
      CREATE MACRO idkey(i,c) AS
        CASE WHEN nullif(trim(i),'') IS NOT NULL THEN 'isin:'||upper(trim(i))
             WHEN try_cast(c AS BIGINT)>0 THEN 'cik:'||try_cast(c AS BIGINT)::VARCHAR END;
      CREATE TEMP TABLE stock_ids AS SELECT ticker,count(DISTINCT nullif(upper(trim(isin)),'')) nisins,
        count(DISTINCT nullif(try_cast(sec_cik AS BIGINT),0)) nciks
      FROM base GROUP BY 1;
      CREATE TEMP TABLE staged AS
      SELECT s.ticker,idkey(b.isin,b.sec_cik) id,
        s.shares_anchor_date::date period,s.sec_filed_on::date filed,
        s.sec_corroborated_shares::double*s.historical_price_split_factor::double shares
      FROM source s JOIN base b ON b.ticker=s.ticker AND b.trade_date=s.trade_date
      JOIN stock_ids i ON i.ticker=b.ticker
      WHERE s.shares_anchor_date IS NOT NULL AND s.sec_filed_on IS NOT NULL AND s.sec_corroborated_shares>0
      AND s.sec_filed_on<s.trade_date AND s.shares_anchor_date<=s.sec_filed_on
      AND s.sec_filed_on-s.shares_anchor_date<=180
      AND s.historical_price_split_factor BETWEEN 0.000001 AND 100000
      AND isfinite(s.sec_corroborated_shares*s.historical_price_split_factor)
      AND idkey(b.isin,b.sec_cik) IS NOT NULL AND (nullif(trim(b.isin),'') IS NOT NULL OR (i.nisins<=1 AND i.nciks=1));
      CREATE TEMP TABLE anchors AS
      SELECT ticker,id,period,filed,median(shares) shares
      FROM staged GROUP BY 1,2,3,4 HAVING max(shares)/min(shares)<=1.000001;
      CREATE TEMP TABLE matches AS
      SELECT a.ticker,a.id,a.filed,a.period,p.period prior_period,p.filed prior_filed,
       100*(a.shares/p.shares-1) shares_outstanding_growth_yoy_pct
      FROM anchors a LEFT JOIN anchors p ON a.ticker=p.ticker AND a.id=p.id 
         AND p.filed<a.filed AND a.period-p.period BETWEEN 350 AND 380
      QUALIFY row_number() OVER (PARTITION BY a.ticker,a.id,a.filed ORDER BY a.period DESC,abs(a.period-p.period-365) ASC NULLS LAST,p.filed DESC NULLS LAST)=1;
      """)
    summary={'definition':'Percent change in split-normalized common shares outstanding versus a dated SEC-corroborated period 350–380 calendar days earlier; based only on filing dates strictly before the trading date. Most recent current report not carried beyond 200 days. A missing or ambiguous report remains null. This is not weighted-average shares, post-split issuance or a market cap modification.',
             'staged':c.execute('select count(*) from staged').fetchall()[0][0],
             'anchors':c.execute('select count(*) from anchors').fetchall()[0][0],
             'matched_report_pairs':c.execute('select count(prior_period) from matches').fetchall()[0][0]}
    print(summary,flush=True)
    chosen=sorted({x.stem[-7:] for x in parts}&(set(a.month) if a.month else {x.stem[-7:] for x in parts}))
    for month in chosen:
      dest=a.out/f'{month}.parquet'; tmp=dest.with_suffix('.part'); rec=dest.with_suffix('.json')
      if dest.exists() and rec.exists():
        v=json.loads(rec.read_text())
        if v['version']==version and v['sha256']==sha(dest):
            continue
      c.read_parquet([str(x) for x in parts if x.stem.endswith(month)],union_by_name=True).create_view('month_base',replace=True)
      c.execute("""
       CREATE OR REPLACE TEMP VIEW out AS
       WITH obs AS (
          SELECT b.ticker,b.trade_date::date trade_date,idkey(b.isin,b.sec_cik) id
          FROM month_base b JOIN stock_ids i USING(ticker)
          WHERE idkey(b.isin,b.sec_cik) IS NOT NULL AND (nullif(trim(b.isin),'') IS NOT NULL OR (i.nisins<=1 AND i.nciks=1)) )
       SELECT x.ticker,x.trade_date,m.shares_outstanding_growth_yoy_pct,m.filed,m.prior_filed,m.period,m.prior_period
       FROM obs x ASOF LEFT JOIN matches m ON x.ticker=m.ticker AND x.id=m.id AND x.trade_date>m.filed
       WHERE x.trade_date-m.filed<=200 AND x.trade_date-m.period<=270 AND isfinite(m.shares_outstanding_growth_yoy_pct);
      """)
      n,u,invalid=c.execute("""SELECT count(*),count(DISTINCT(ticker,trade_date)),
       count(*) FILTER(WHERE NOT(prior_period<prior_filed AND prior_filed<filed AND period<=filed AND filed<trade_date)) FROM out""").fetchall()[0]
      assert (n,0)==(u,invalid)
      c.execute(f"COPY (SELECT ticker,trade_date,shares_outstanding_growth_yoy_pct FROM out ORDER BY ticker,trade_date) TO {q(tmp)} (FORMAT PARQUET,COMPRESSION ZSTD)")
      assert c.execute(f"SELECT count(*) FROM read_parquet({q(tmp)})").fetchall()[0][0]==n
      tmp.replace(dest)
      write(rec,{'month':month,'populated':n,'sha256':sha(dest),'version':version})
      print(month,n,flush=True)
    summary['months']=len(chosen)
    summary['populated']=sum(json.loads((a.out/f'{m}.json').read_text())['populated'] for m in chosen)
    write(a.out/'share_growth_summary.json',summary)
    print(summary,flush=True)
if __name__=='__main__':main()

