"""Derive point-in-time standalone SEC quarter cash flows from exact-tag fiscal YTD."""
import argparse,glob,hashlib,json,re,time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import duckdb
Q=lambda s:"'"+str(s).replace("'","''")+"'"
def pq(p):return 'read_parquet(['+','.join(map(Q,p))+'],union_by_name=true)'
CF={'operating_cash_flow':'NetCashProvidedByUsedInOperatingActivities','investing_cash_flow':'NetCashProvidedByUsedInInvestingActivities',
    'financing_cash_flow':'NetCashProvidedByUsedInFinancingActivities','capex':'PaymentsToAcquirePropertyPlantAndEquipment'}
def sha(p):
 with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def copy(c,p,q):
 t=p.with_suffix('.tmp');c.execute(f'COPY ({q}) TO {Q(t)} (FORMAT PARQUET,COMPRESSION ZSTD)');t.replace(p)
def tempc():
 return duckdb.connect(config={'threads':1,'memory_limit':'310MB','preserve_insertion_order':False})
def prep(a,files):
 dst=a.out/'cashflow_observations.parquet'; j=dst.with_suffix('.json')
 if dst.exists() and j.exists():
  o=json.loads(j.read_text())
  if o.get('sha256')==sha(dst) and o.get('input_file_hashes')==[sha(p) for p in files] and o.get('code_hash')==sha(__file__):return o
 with tempc() as c:
  c.execute(f"""CREATE TEMP TABLE statements AS
    SELECT DISTINCT adsh,cik,form,financial_period_end period_end,public_on,accepted_local,tag,periods,cast(amount AS DOUBLE) amount
    FROM {pq(files)}
    WHERE tag IN ({','.join(map(Q,CF.values()))}) AND periods BETWEEN 1 AND 4
    AND upper(units)='USD' AND lower(taxonomy_version) LIKE 'us-gaap/%'
    AND financial_period_end=fact_period_end AND public_on>=financial_period_end AND public_on>=greatest(filed_on,accepted_local::date)
    AND regexp_matches(form,'^10-[KQ](/A)?$')
    QUALIFY count(distinct amount) OVER(PARTITION BY adsh,tag,periods,financial_period_end)=1;
    CREATE TEMP TABLE definitive AS
    SELECT adsh,cik,period_end,public_on,accepted_local,tag,amount,TRUE direct FROM statements WHERE periods=1
    UNION ALL
    SELECT e.adsh,e.cik,e.period_end,e.public_on,e.accepted_local,e.tag,e.amount-b.amount amount,FALSE direct
    FROM statements e JOIN statements b
      ON e.cik=b.cik AND e.tag=b.tag AND e.periods=b.periods+1
      AND b.public_on<e.public_on AND date_diff('day',b.period_end,e.period_end) BETWEEN 76 AND 110
      AND b.form LIKE '10-Q%' AND ((e.periods=4 AND e.form LIKE '10-K%') OR (e.periods IN (2,3) AND e.form LIKE '10-Q%'))
    WHERE e.periods BETWEEN 2 AND 4
     AND NOT EXISTS(SELECT 1 FROM statements d WHERE d.adsh=e.adsh AND d.tag=e.tag AND d.period_end=e.period_end AND d.periods=1)
    QUALIFY row_number() OVER(PARTITION BY e.adsh,e.period_end,e.tag ORDER BY b.period_end DESC,b.public_on DESC,b.accepted_local DESC,b.adsh DESC)=1;
    """)
  copy(c,dst,"""SELECT * FROM definitive WHERE isfinite(amount)
     AND (tag<>'PaymentsToAcquirePropertyPlantAndEquipment' OR amount>=0)
     QUALIFY row_number() OVER(PARTITION BY cik,period_end,public_on,tag ORDER BY direct DESC,accepted_local DESC,adsh DESC)=1
     ORDER BY cik,period_end,public_on,tag""")
  o=dict(sha256=sha(dst),input_file_hashes=[sha(p) for p in files],code_hash=sha(__file__))
  o['direct'],o['difference']=c.execute(f"SELECT count(*) FILTER(WHERE direct),count(*) FILTER(WHERE NOT direct) FROM read_parquet({Q(dst)})").fetchone()
  t=j.with_suffix('.tmp');t.write_text(json.dumps(o,indent=2)+'\n');t.replace(j)
  return o
def month(a,k,parts):
 fund=Path(a.fund)/(k+'.parquet');info=fund.with_suffix('.json')
 deadline=time.monotonic()+900
 while not info.exists():
  if time.monotonic()>deadline:raise RuntimeError('Base recovery unavailable: '+k)
  time.sleep(1)
 receipt=json.loads(info.read_text())
 if sha(fund)!=receipt['sha256']:raise ValueError('Base fund overlay checksum')
 out=a.out/'monthly'/(k+'.parquet'); rec=out.with_suffix('.json')
 sign=hashlib.sha256((sha(__file__)+receipt['sha256']+sha(a.out/'cashflow_observations.parquet')).encode()).hexdigest()
 if out.exists() and rec.exists():
  r=json.loads(rec.read_text())
  if r.get('signature')==sign and sha(out)==r['sha256']:return r
 with tempc() as c:
  c.execute(f'CREATE VIEW m AS SELECT * FROM {pq(parts)}')
  fields={x[0] for x in c.execute('DESCRIBE m').fetchall()}
  mom=lambda n:'m."'+n+'"' if n in fields else 'NULL'
  qdate="try_cast("+mom('syncster_quarter_filed')+" AS DATE) < m.trade_date AND try_cast("+mom('syncster_quarter_period_end')+" AS DATE) < m.trade_date"
  adate='try_cast('+mom('alphadojo_quarter_public_on')+' AS DATE)<m.trade_date AND try_cast('+mom('alphadojo_quarter_report_period_end')+' AS DATE)<m.trade_date AND upper('+mom('alphadojo_quarter_currency')+") IN ('USD','US DOLLAR','US DOLLARS')"
  vals=', '.join(f'CASE WHEN {qdate} THEN try_cast({mom("syncster_quarter_"+x)} AS DOUBLE) END p_{x}, f.quarter_{x} f_{x}' for x in CF)
  c.execute(f"""CREATE TEMP TABLE k AS
    SELECT m.ticker,m.trade_date::date trade_date,try_cast({mom('sec_cik')} AS BIGINT) cik,
      coalesce(CASE WHEN {qdate} THEN try_cast({mom('syncster_quarter_period_end')} AS DATE)
        WHEN {adate} THEN try_cast({mom('alphadojo_quarter_report_period_end')} AS DATE) END,f.quarter_end) period_end,{vals},
      coalesce(CASE WHEN {qdate} THEN try_cast({mom('syncster_quarter_cash')} AS DOUBLE) END,f.quarter_cash) cash,
      coalesce(CASE WHEN {qdate} THEN try_cast({mom('syncster_quarter_revenue')} AS DOUBLE)
           WHEN {adate} THEN try_cast({mom('alphadojo_quarter_total_operating_revenue')} AS DOUBLE) END,f.quarter_revenue) revenue,
      CASE WHEN {qdate} THEN try_cast({mom('syncster_quarter_free_cash_flow')} AS DOUBLE) END original_fcf
     FROM m JOIN read_parquet({Q(fund)}) f ON m.ticker=f.ticker AND m.trade_date=f.trade_date;
     CREATE TEMP TABLE observed AS SELECT cik,period_end,public_on,tag,amount,direct
       FROM read_parquet({Q(a.out/'cashflow_observations.parquet')})
       WHERE (cik,period_end) IN (SELECT cik,period_end FROM k WHERE cik IS NOT NULL AND period_end IS NOT NULL);""")
  joins='';var=[];var_check=[]
  for n,(metric,tag) in enumerate(CF.items()):
   t=f'r{n}'
   c.execute(f"CREATE TEMP VIEW {t} AS SELECT cik,period_end,public_on,amount,direct FROM observed WHERE tag={Q(tag)}")
   joins+=f' ASOF LEFT JOIN {t} ON k.cik={t}.cik AND k.period_end={t}.period_end AND k.trade_date>{t}.public_on'
   elig=f"CASE WHEN (k.trade_date-k.period_end)<=180 AND k.p_{metric} IS NULL AND k.f_{metric} IS NULL THEN {t}.amount END"
   var.append(f'{elig} quarter_{metric}')
   var.append(f'coalesce(k.p_{metric},k.f_{metric},{elig}) effective_{metric}')
   var_check.append(f'{t}.public_on')
  c.execute(f"""CREATE TEMP TABLE raw AS SELECT k.ticker,k.trade_date,k.cash,k.revenue,k.original_fcf,{','.join(var)},
     greatest({','.join(var_check)}) latest_public_on
     FROM k {joins};""")
  ext="""
    SELECT ticker,trade_date,quarter_operating_cash_flow,quarter_investing_cash_flow,quarter_financing_cash_flow,quarter_capex,
    CASE WHEN effective_capex>=0 AND original_fcf IS NULL THEN effective_operating_cash_flow-effective_capex END quarter_free_cash_flow,
    CASE WHEN effective_capex>=0 AND revenue>0 THEN (effective_operating_cash_flow-effective_capex)*100.0/revenue END quarter_free_cash_flow_margin_pct,
    CASE WHEN cash>=0 AND effective_capex>=0 AND effective_operating_cash_flow-effective_capex<0
       THEN 3.0*cash/(effective_capex-effective_operating_cash_flow) END quarter_cash_runway_months
    FROM raw"""
  count,uniq,late=c.execute('SELECT count(*),count(distinct(ticker,trade_date)),count(*) FILTER(WHERE latest_public_on>=trade_date) FROM raw').fetchone()
  assert count==uniq==receipt['rows'] and late==0,(k,count,uniq,late)
  outputs=list(CF)+['free_cash_flow','free_cash_flow_margin_pct','cash_runway_months']
  stats=c.execute('SELECT '+','.join(f'count(quarter_{x})' for x in outputs)+' FROM ('+ext+')').fetchone()
  copy(c,out,ext+' ORDER BY trade_date,ticker')
  r=dict(month=k,sha256=sha(out),signature=sign,rows=count,counts=dict(zip(['quarter_'+x for x in outputs],stats)))
  t=rec.with_suffix('.tmp');t.write_text(json.dumps(r,indent=2)+'\n');t.replace(rec)
  return r
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--out',type=Path,required=True);p.add_argument('--parts',required=True);p.add_argument('--sec',required=True);p.add_argument('--fund',required=True);p.add_argument('--month');p.add_argument('--workers',type=int,default=2);a=p.parse_args()
 (a.out/'monthly').mkdir(parents=True,exist_ok=True)
 files=sorted(glob.glob(a.sec)); assert files
 print(prep(a,files),flush=True)
 by={}
 for x in glob.glob(a.parts):
  m=re.fullmatch(r'Year[1-6]_(\d{4}_\d{2})\.parquet',Path(x).name)
  if m and (not a.month or m[1]==a.month):by.setdefault(m[1],[]).append(x)
 assert by
 done=[]
 with ThreadPoolExecutor(max_workers=a.workers) as e:
  for r in e.map(lambda k:month(a,k,by[k]),sorted(by)):
   done.append(r); print(r['month'],r['rows'],r['counts'],flush=True)
 d=dict(months=len(done),rows=sum(x['rows'] for x in done),counts={k:sum(x['counts'][k] for x in done) for k in done[0]['counts']})
 print(d,flush=True)
 (a.out/('sample_'+a.month+'.json' if a.month else 'audit.json')).write_text(json.dumps(d,indent=2)+'\n')
if __name__=='__main__':main()
