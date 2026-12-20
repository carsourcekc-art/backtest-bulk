"""Conservative exclusion map, not a market-data editor."""
import argparse, csv, json
from pathlib import Path
import duckdb

HEADER='ticker trade_date security_id decision reason evidence_source evidence_asof evidence_id'.split()
PROTECT={'QQQ','SPY','DIA','IWM','VTI','VOO','IVV','VIX','NDX','SPX','RUT','DJI','CMRX','MRO'}
KINDS={'preferred','warrant','right','spac_unit','bundled_unit','bond','etf','etn','investment_fund','non_equity','foreign_only','otc_only'}
SECURITY_SOURCES={'sec_filing_cover','listing_security_master','sec_13f_same_cusip'}
LISTING_SOURCES={'exchange_bulletin','finra_otc_interval','official_listing_register'}
ID="regexp_full_match(upper(trim(isin::VARCHAR)),'[A-Z]{2}[A-Z0-9]{9}[0-9]')"
def ident(x):return '"'+x.replace('"','""')+'"'
def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--master-projection',action='append',required=True)
 p.add_argument('--dated-evidence',action='append',default=[],help='Optional CSV with ticker,security_id,kind,from_date,to_date,evidence_asof,evidence_id,source,exclusive,completed_history.')
 p.add_argument('--out',type=Path,required=True);p.add_argument('--proof',type=Path,required=True)
 p.add_argument('--candidate-13f',action='store_true',help='Permit 13F class hints for REVIEW ONLY; do not use results directly in production.')
 p.add_argument('--protect',action='append',default=[])
 a=p.parse_args(); d=duckdb.connect(config={'threads':'2','memory_limit':'700MB','preserve_insertion_order':False})
 r=d.read_parquet(a.master_projection,union_by_name=True);r.create_view('master')
 for k in ('ticker','trade_date','isin','exchange'):
  if k not in r.columns:raise ValueError('Missing source key/evidence field '+k)
 d.execute(f"""CREATE TEMP VIEW base AS SELECT ticker::VARCHAR ticker,trade_date::DATE trade_date,
 CASE WHEN {ID} THEN upper(trim(isin::VARCHAR)) END security_id,
 upper(trim(exchange::VARCHAR)) exchange FROM master""")
 d.execute("""CREATE TEMP TABLE provenance(ticker VARCHAR, security_id VARCHAR, kind VARCHAR, from_date DATE,to_date DATE,
 evidence_asof DATE,evidence_id VARCHAR,source VARCHAR,exclusive BOOLEAN, completed_history BOOLEAN)""")
 for f in a.dated_evidence:
  d.execute("""INSERT INTO provenance SELECT ticker,upper(trim(security_id)),lower(trim(kind)),
  try_cast(from_date AS DATE),try_cast(to_date AS DATE),try_cast(evidence_asof AS DATE),evidence_id,source,
  try_cast(exclusive AS BOOLEAN),try_cast(completed_history AS BOOLEAN) FROM read_csv(?,all_varchar=true)""",[f])
 sec={'sec13f_reported_class_hint','sec13f_us_cusip_from_original_isin','sec13f_latest_available_filing_date','sec13f_report_period','sec13f_reported_filer_ciks_partial'}
 if a.candidate_13f and sec<=set(r.columns):
  d.execute(f"""INSERT INTO provenance SELECT DISTINCT ticker,upper(trim(isin::VARCHAR)),'preferred',
      trade_date,trade_date,sec13f_latest_available_filing_date,
      'CUSIP:'||sec13f_us_cusip_from_original_isin||';period:'||sec13f_report_period::VARCHAR||';filers:'||sec13f_reported_filer_ciks_partial::VARCHAR,
      'sec_13f_same_cusip',false,true FROM master
      WHERE {ID} AND left(upper(isin),2)='US' AND substring(upper(isin),3,9)=sec13f_us_cusip_from_original_isin
        AND sec13f_reported_class_hint='preferred' AND sec13f_reported_filer_ciks_partial>=2
        AND sec13f_report_period<=sec13f_latest_available_filing_date AND sec13f_latest_available_filing_date<=trade_date
        AND date_diff('day',sec13f_latest_available_filing_date,trade_date) BETWEEN 0 AND 90""")
 d.execute("CREATE TEMP TABLE protected(ticker VARCHAR)")
 d.executemany("INSERT INTO protected VALUES (?)",[(x,) for x in (PROTECT|set(a.protect))])
 def vals(s):return "','".join(sorted(s))
 d.execute(f"""CREATE TEMP TABLE validated AS SELECT DISTINCT * FROM provenance
 WHERE regexp_full_match(security_id,'[A-Z]{{2}}[A-Z0-9]{{9}}[0-9]')
   AND from_date IS NOT NULL AND to_date IS NOT NULL AND to_date>=from_date AND evidence_asof IS NOT NULL
   AND trim(evidence_id)<>'' AND completed_history
   AND ((kind IN ('foreign_only','otc_only') AND exclusive AND source IN ('{vals(LISTING_SOURCES)}'))
      OR (kind NOT IN ('foreign_only','otc_only') AND kind IN ('{vals(KINDS)}') AND source IN ('{vals(SECURITY_SOURCES)}'))
      OR kind='eligible_us_common')""")
 d.execute("""CREATE TEMP TABLE result AS
 WITH candidates AS (SELECT DISTINCT b.ticker,b.trade_date,b.security_id,v.kind,v.source,v.evidence_asof,v.evidence_id
   FROM base b JOIN validated v ON b.ticker=v.ticker AND b.security_id=v.security_id
     AND b.trade_date BETWEEN v.from_date AND v.to_date
   ANTI JOIN protected p ON upper(b.ticker)=upper(p.ticker)
   WHERE v.kind<>'eligible_us_common'
     AND (v.kind NOT IN ('foreign_only','otc_only') OR
       (b.exchange NOT LIKE '%NASDAQ%' AND b.exchange NOT LIKE '%NYSE%' AND b.exchange NOT LIKE 'CBOE%' 
        AND b.exchange NOT IN ('TXSE','IEX','AMEX','ARCA','MEMX')))
   AND NOT EXISTS (SELECT 1 FROM validated w WHERE w.ticker=b.ticker AND w.security_id=b.security_id
      AND b.trade_date BETWEEN w.from_date AND w.to_date AND w.kind='eligible_us_common')
 ),
 collision AS (SELECT c.ticker,c.trade_date FROM candidates c JOIN base b USING(ticker,trade_date)
   GROUP BY c.ticker,c.trade_date HAVING count(distinct b.security_id)>1 OR count(*) FILTER (WHERE b.security_id IS NULL)>0),
 unique_kind AS (SELECT ticker,trade_date FROM candidates GROUP BY 1,2 HAVING count(distinct kind)=1)
 SELECT c.ticker,c.trade_date,c.security_id,'exclude_confirmed' decision,c.kind reason,c.source evidence_source,
 c.evidence_asof,c.evidence_id FROM candidates c SEMI JOIN unique_kind USING(ticker,trade_date)
 ANTI JOIN collision USING(ticker,trade_date)
 QUALIFY row_number() OVER(PARTITION BY ticker,trade_date ORDER BY evidence_asof DESC,evidence_source,evidence_id)=1
 ORDER BY trade_date,ticker""")
 a.out.parent.mkdir(parents=True,exist_ok=True);tmp=a.out.with_suffix('.tmp')
 d.execute("COPY result TO ? (HEADER,FORMAT CSV)",[str(tmp)]);tmp.replace(a.out)
 declared=d.execute("SELECT reason,count(*),count(distinct ticker),min(trade_date),max(trade_date) FROM result GROUP BY 1").fetchall()
 a.proof.write_text(json.dumps({'rows':sum(x[1] for x in declared),'by_reason':declared,
   'classification':'Omitted means retain. Foreign/OTC requires an exclusive dated official evidence interval, plus no contradictory same-row venue. No historical exclusion from static quote data, unknowns, price, volume, market cap or news.'},default=str,indent=2)+'\n')
if __name__=='__main__':main()
