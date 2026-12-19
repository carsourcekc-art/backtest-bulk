"""Fill previously blank cap categories; keep source holdings and all outputs private."""
import argparse,csv,json
from pathlib import Path
import duckdb

def macro(x):
 return f"""CASE WHEN {x}<5e7 THEN 'Nano' WHEN {x}<3e8 THEN 'Micro' WHEN {x}<2e9 THEN 'Small' WHEN {x}<1e10 THEN 'Mid' WHEN {x}<2e11 THEN 'Large' ELSE 'Mega' END"""
def main():
 p=argparse.ArgumentParser(description=__doc__)
 for k in ('parts','caps','shares','submissions','nonderiv','alias','out'):p.add_argument('--'+k,type=Path,required=True)
 a=p.parse_args();a.out.mkdir(parents=True,exist_ok=True)
 c=duckdb.connect(config={'threads':3,'memory_limit':'2GB','temp_directory':str(a.out/'spill'),'preserve_insertion_order':False})
 c.read_parquet(str(a.parts/'*.parquet'),union_by_name=True).create_view('stock')
 c.read_parquet(str(a.caps/'????_??.parquet')).create_view('caps')
 c.read_parquet(str(a.submissions)).create_view('sec')
 c.read_parquet(str(a.nonderiv)).create_view('trade')
 c.read_parquet(str(a.alias)).create_view('aliases')
 c.read_csv(str(a.shares/'sec_reported_shares_*.csv.gz'),header=True).create_view('share_source')
 c.execute("""CREATE MACRO parse_day(x) AS coalesce(try_cast(x AS DATE),try_strptime(x,'%d-%b-%Y')::DATE,try_strptime(x,'%m/%d/%Y')::DATE);
 CREATE TABLE filing_symbols AS SELECT accession_number,upper(trim(issuertradingsymbol)) ticker,try_cast(issuercik AS BIGINT) cik,parse_day(filing_date) filed
 FROM sec WHERE regexp_full_match(upper(trim(issuertradingsymbol)),'[A-Z][A-Z0-9.-]{0,11}') AND try_cast(issuercik AS BIGINT)>0;
 CREATE TABLE ids AS WITH obs AS (SELECT ticker,cik,min(filed) first_seen,max(filed) last_seen,count(DISTINCT filed) n FROM filing_symbols GROUP BY 1,2)
 SELECT ticker,max(cik) cik,min(first_seen) first_seen,max(last_seen) last_seen,sum(n) evidence_dates
 FROM obs GROUP BY 1 HAVING count(*)=1 AND sum(n)>=2;
 CREATE TABLE missing AS SELECT p.ticker,p.trade_date d,p.open,p.high,p.low,p.close,p.price_basis,
   nullif(try_cast(p.sec_cik AS BIGINT),0) existing_cik,
   CASE WHEN i.ticker IS NOT NULL AND p.trade_date BETWEEN i.first_seen-INTERVAL 300 DAY AND i.last_seen+INTERVAL 300 DAY
    AND (try_cast(p.sec_cik AS BIGINT) IS NULL OR try_cast(p.sec_cik AS BIGINT)=i.cik) THEN i.cik END matched_cik
 FROM stock p JOIN caps k USING(ticker,trade_date)
 LEFT JOIN ids i USING(ticker)
 WHERE k.cap IS NULL AND p.close>0 AND isfinite(p.close)
 AND p.ticker NOT IN ('VLCN'); -- documented repeated reverse splits require a separate price-basis rebuild
 CREATE TABLE native_dates AS SELECT s.ticker,s.cik,parse_day(t.trans_date) d,try_cast(t.trans_pricepershare AS DOUBLE) px
 FROM trade t JOIN filing_symbols s USING(accession_number) JOIN ids i ON s.ticker=i.ticker AND s.cik=i.cik
 WHERE s.ticker IN (SELECT DISTINCT ticker FROM missing WHERE matched_cik IS NOT NULL)
 AND upper(trim(t.trans_code)) IN ('P','S')
 AND regexp_matches(lower(t.security_title),'common (stock|shares)|ordinary shares')
 AND NOT regexp_matches(lower(t.security_title),'preferred|warrant|unit|option|depositary|class [b-z]')
 AND try_cast(t.trans_pricepershare AS DOUBLE)>0
 AND parse_day(t.trans_date)<=s.filed AND s.filed-parse_day(t.trans_date)<=30;
 CREATE TABLE ratios AS SELECT t.ticker,t.cik,t.d,median(t.px/p.close) scale
 FROM native_dates t JOIN stock p ON p.ticker=t.ticker AND p.trade_date=t.d
 WHERE p.close>0 AND p.high>=p.low AND p.low>0 AND abs(ln(p.high/p.low))<0.5
   AND t.px/p.close BETWEEN 0.0005 AND 2000
 GROUP BY 1,2,3 HAVING max(t.px)/min(t.px)<=1.12;
 CREATE TABLE scale AS WITH k AS (
 SELECT ticker,cik,median(scale) scale,count(*) n,quantile_cont(scale,.1) low,quantile_cont(scale,.9) high,
 min(d) first_price_check,max(d) last_price_check FROM ratios GROUP BY 1,2
 ) SELECT * FROM k WHERE n>=2 AND high/low<=1.23;
 CREATE TABLE shares_exact AS WITH s AS (
 SELECT CAST(cik AS BIGINT) cik,CAST(shares_date AS DATE) shares_date,CAST(filed AS DATE) filed,CAST(shares AS DOUBLE) shares,
  tag,accession,issuer_name
 FROM share_source
 ), priority AS (
 SELECT *,min(CASE WHEN tag='EntityCommonStockSharesOutstanding' THEN 0 ELSE 1 END)
  OVER (PARTITION BY cik,shares_date,filed) best FROM s
 ), clean AS (
 SELECT cik,shares_date,filed,median(shares) shares,min(accession) accession,any_value(issuer_name) issuer_name
 FROM priority WHERE best=CASE WHEN tag='EntityCommonStockSharesOutstanding' THEN 0 ELSE 1 END
 GROUP BY 1,2,3 HAVING max(shares)/min(shares)<=1.04
 ) SELECT *, lag(shares) OVER (PARTITION BY cik ORDER BY filed,shares_date) preceding_report_shares FROM clean
 QUALIFY row_number() OVER(PARTITION BY cik,filed ORDER BY shares_date DESC,accession)=1;
 CREATE TABLE alias_proof AS
 SELECT x.ticker,x.trade_date,x.cap,x.category,
 x.anchor_ticker,coalesce(m.matched_cik,m.existing_cik) cik,x.anchor_quality
 FROM aliases x JOIN missing m ON x.ticker=m.ticker AND x.trade_date=m.d
 JOIN stock p ON p.ticker=x.anchor_ticker AND p.trade_date=x.trade_date
 LEFT JOIN ids i ON i.ticker=x.anchor_ticker AND x.trade_date BETWEEN i.first_seen-INTERVAL 300 DAY AND i.last_seen+INTERVAL 300 DAY
 WHERE coalesce(m.matched_cik,m.existing_cik)=coalesce(nullif(try_cast(p.sec_cik AS BIGINT),0),i.cik);""")
 c.execute(f"""CREATE TABLE candidates AS
 WITH priced AS (
 SELECT m.*,CASE WHEN m.price_basis IN ('raw','raw_unadjusted','unadjusted') THEN 1
   WHEN s.scale BETWEEN .96 AND 1.04 THEN 1
   WHEN s.scale IS NOT NULL THEN s.scale END scale,
   s.first_price_check,s.last_price_check
 FROM missing m LEFT JOIN scale s ON m.ticker=s.ticker AND m.matched_cik=s.cik
  AND m.d BETWEEN s.first_price_check-INTERVAL 400 DAY AND s.last_price_check+INTERVAL 400 DAY
 WHERE m.matched_cik IS NOT NULL
 ), prior AS (
 SELECT p.*,f.shares,f.shares_date,f.filed,f.accession,f.issuer_name,f.preceding_report_shares
 FROM priced p ASOF LEFT JOIN shares_exact f ON p.matched_cik=f.cik AND p.d>f.filed
 ), combined AS (
 SELECT a.*, f.shares later_shares,f.shares_date later_shares_date,f.filed later_filed,f.accession later_accession,f.issuer_name later_name
 FROM prior a ASOF LEFT JOIN shares_exact f ON a.matched_cik=f.cik AND a.d<=f.filed
 ), val AS (
 SELECT *,CASE WHEN filed IS NOT NULL AND d-filed<=365 THEN shares
  WHEN later_filed IS NOT NULL AND later_filed-d<=180 AND abs(d-later_shares_date)<=220 THEN later_shares END sized_shares
 FROM combined
 ), possible AS (
 SELECT ticker,d trade_date,matched_cik cik,close,price_basis,scale,
   close*scale*sized_shares cap, close*sized_shares unverified_basis_cap,
   CASE WHEN filed IS NOT NULL AND d-filed<=365 THEN filed ELSE later_filed END source_filing_date,
   CASE WHEN filed IS NOT NULL AND d-filed<=365 THEN shares_date ELSE later_shares_date END source_shares_date,
   CASE WHEN filed IS NOT NULL AND d-filed<=365 THEN accession ELSE later_accession END accession,
   coalesce(issuer_name,later_name) issuer_name,
   sized_shares,case when preceding_report_shares>0 then shares/preceding_report_shares end share_ratio,
   CASE WHEN filed IS NOT NULL AND d-filed<=365 THEN 'estimated_from_filed_shares' ELSE 'estimated_from_later_filed_shares' END quality
 FROM val WHERE sized_shares IS NOT NULL
 )
 SELECT *,CASE WHEN cap>0 THEN {macro('cap')} END category FROM possible""")
 c.execute("""CREATE TABLE fill AS
 SELECT ticker,trade_date,cap,category,
 CASE WHEN anchor_quality='verified' THEN 'historical_alias_verified_cap' ELSE 'historical_alias_estimated_cap' END quality,
 cik,anchor_ticker,NULL::DATE source_filing_date,NULL::DATE source_shares_date,NULL::BIGINT sized_shares,
 NULL::DOUBLE price_scale,NULL::VARCHAR accession FROM alias_proof
 UNION ALL
 SELECT p.ticker,p.trade_date,p.cap,p.category,p.quality,p.cik,NULL,p.source_filing_date,p.source_shares_date,p.sized_shares,p.scale,p.accession
 FROM candidates p ANTI JOIN alias_proof a USING(ticker,trade_date)
 WHERE p.cap>0 AND p.cap<2e11 AND isfinite(p.cap) AND (p.share_ratio IS NULL OR p.share_ratio BETWEEN .2 AND 5)
 """)
 c.execute(f"""INSERT INTO fill
 WITH marked AS (
 SELECT m.ticker,m.d,m.close,m.price_basis,m.matched_cik,c.cap,c.category,
  CASE WHEN c.cap IS NOT NULL THEN struct_pack(d:=m.d,c:=c.cap,category:=c.category,px:=m.close,basis:=m.price_basis) END anchor
 FROM missing m LEFT JOIN fill c ON c.ticker=m.ticker AND c.trade_date=m.d
 WHERE m.matched_cik IS NOT NULL
 ), w AS (
 SELECT *,last_value(anchor IGNORE NULLS) OVER (PARTITION BY ticker,matched_cik ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) l,
 first_value(anchor IGNORE NULLS) OVER (PARTITION BY ticker,matched_cik ORDER BY d ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) r
 FROM marked
 ), v AS (
 SELECT *,CASE
  WHEN l.category=r.category AND r.d-l.d<=450 THEN l.c+(r.c-l.c)*(d-l.d)::DOUBLE/(r.d-l.d)
  WHEN d-l.d<=90 AND l.basis=price_basis AND close/l.px BETWEEN .5 AND 2 THEN l.c*close/l.px
  WHEN r.d-d<=90 AND r.basis=price_basis AND close/r.px BETWEEN .5 AND 2 THEN r.c*close/r.px END modeled
 FROM w WHERE cap IS NULL
 )
 SELECT ticker,d,modeled,{macro('modeled')},CASE WHEN l.category=r.category AND r.d-l.d<=450 THEN 'estimated_between_same_size_band'
 WHEN d-l.d<=90 AND l.basis=price_basis AND close/l.px BETWEEN .5 AND 2 THEN 'estimated_nearby_earlier_cap'
 ELSE 'estimated_nearby_later_cap' END,matched_cik,NULL,NULL,NULL,NULL,NULL,NULL
 FROM v WHERE modeled>0 AND isfinite(modeled)""")
 # BGNE/ONC traded in ADSs, 13 ordinary shares per ADS. Correct only inferred
 # rows demonstrably carrying the ordinary-share count on an ADS quote.
 c.execute(f"""UPDATE fill f SET cap=f.cap/13,category={macro('f.cap/13')},quality='ads_ratio_corrected_estimate'
 FROM missing m WHERE f.ticker=m.ticker AND f.trade_date=m.d AND f.cik=1651308
 AND f.ticker IN ('BGNE','ONC') AND f.cap/m.close>500000000""")
 assert c.execute("SELECT count(*)=count(DISTINCT(ticker,trade_date)) FROM fill").fetchone()[0]
 assert c.execute("SELECT count(*)=0 FROM fill f LEFT JOIN caps c USING(ticker,trade_date) WHERE c.ticker IS NULL OR c.cap IS NOT NULL").fetchone()[0]
 c.execute("""COPY (SELECT * FROM fill ORDER BY trade_date,ticker) TO ? (FORMAT parquet,COMPRESSION zstd)""",[str(a.out/'Recovered_Market_Caps.parquet')])
 c.execute("""COPY (SELECT ticker,trade_date,category AS market_cap_category,round(cap)::BIGINT AS market_cap,quality AS market_cap_quality FROM fill ORDER BY trade_date,ticker) TO ? (HEADER)""",[str(a.out/'Recovered_Market_Caps.csv')])
 c.execute("""COPY (SELECT ticker,trade_date,cik,sized_shares,accession,source_filing_date,CASE WHEN unverified_basis_cap BETWEEN 1 AND 2e12 THEN round(unverified_basis_cap)::BIGINT END approximate_cap,price_basis FROM candidates WHERE cap IS NULL ORDER BY ticker,trade_date) TO ? (FORMAT parquet, COMPRESSION zstd)""",[str(a.out/'Price_Basis_Unresolved.parquet')])
 kind=c.execute("SELECT quality,count(*),count(distinct ticker) FROM fill GROUP BY 1 ORDER BY 1").fetchall()
 count=c.execute("SELECT count(*) stock_dates,count(cap) filled FROM caps").fetchone()
 new=sum(x[1] for x in kind)
 summary=dict(stock_dates=count[0],previously_filled=count[1],newly_filled=new,coverage_pct=(count[1]+new)*100/count[0],unresolved=count[0]-count[1]-new,methods=kind,
     trades_with_filed_shares_no_price_scale=c.execute('SELECT count(*) FROM candidates WHERE cap IS NULL').fetchone()[0])
 (a.out/'Recovery_Summary.json').write_text(json.dumps(summary,indent=2)+'\n');print(summary,flush=True)
if __name__=='__main__': main()
