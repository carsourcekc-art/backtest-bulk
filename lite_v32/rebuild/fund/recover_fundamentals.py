"""Private local SEC/FINRA/Snapshot recovery. Publish this code, never paths/configs or output data."""
import argparse, calendar, csv, glob, hashlib, json, re, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import duckdb

# Standard-US-GAAP consolidated facts only (no segments/co-registrants). Explicit
# taxonomy, units and duration, in precedence order for synonymous concepts.
METRICS={
'assets':(0,'USD','Assets'),
'equity':(0,'USD','StockholdersEquity'),
'liabilities':(0,'USD','Liabilities'),
'current_assets':(0,'USD','AssetsCurrent'),
'current_liabilities':(0,'USD','LiabilitiesCurrent'),
'cash':(0,'USD','CashAndCashEquivalentsAtCarryingValue'),
'long_term_debt':(0,'USD','LongTermDebtNoncurrent'),
'current_long_term_debt':(0,'USD','LongTermDebtCurrent'),
'short_term_borrowings':(0,'USD','ShortTermBorrowings'),
'revenue':(1,'USD','RevenueFromContractWithCustomerExcludingAssessedTax Revenues SalesRevenueNet'),
'gross_profit':(1,'USD','GrossProfit'),
'operating_income':(1,'USD','OperatingIncomeLoss'),
'net_income':(1,'USD','NetIncomeLoss'),
'eps_basic':(1,'USD','EarningsPerShareBasic EarningsPerShareBasicAndDiluted'),
'eps_diluted':(1,'USD','EarningsPerShareDiluted EarningsPerShareBasicAndDiluted'),
'operating_cash_flow':(1,'USD','NetCashProvidedByUsedInOperatingActivities'),
'investing_cash_flow':(1,'USD','NetCashProvidedByUsedInInvestingActivities'),
'financing_cash_flow':(1,'USD','NetCashProvidedByUsedInFinancingActivities'),
'capex':(1,'USD','PaymentsToAcquirePropertyPlantAndEquipment'),
}
ANNUAL=('revenue','net_income','eps_diluted','operating_cash_flow')
ALPHA={'revenue':'total_operating_revenue','gross_profit':'gross_profit_amount','eps_basic':'eps_basic','eps_diluted':'eps_diluted'}
DERIV={
'quarter_free_cash_flow':'ocf - capex',
'quarter_current_ratio':'current_assets / CASE WHEN current_liabilities>0 THEN current_liabilities END',
'quarter_gross_margin':'gross_profit / CASE WHEN revenue>0 THEN revenue END',
'quarter_operating_margin':'operating_income / CASE WHEN revenue>0 THEN revenue END',
'quarter_net_margin':'net_income / CASE WHEN revenue>0 THEN revenue END',
'quarter_free_cash_flow_margin_pct':'100.0*(ocf-capex) / CASE WHEN revenue>0 THEN revenue END',
'quarter_cash_runway_months':'3.0*cash / CASE WHEN (ocf-capex)<0 THEN -(ocf-capex) END',
'quarter_cash_to_current_liabilities':'cash / CASE WHEN current_liabilities>0 THEN current_liabilities END',
'quarter_noncurrent_debt_to_cash':'long_term_debt / CASE WHEN cash>0 THEN cash END',
'quarter_noncurrent_debt_to_assets':'long_term_debt / CASE WHEN assets>0 THEN assets END',
}
Q=lambda s:"'"+str(s).replace("'","''")+"'"
I=lambda s:'"'+s.replace('"','""')+'"'
def sha(p):
 with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def paths(xs):return '['+','.join(Q(x) for x in xs)+']'
def fglob(p):
 res=sorted(glob.glob(p,recursive=True))
 if not res:raise FileNotFoundError(p)
 return res
def connect(out,mem):
 return duckdb.connect(config={'threads':1,'memory_limit':mem,'preserve_insertion_order':False,'temp_directory':str(out/'spill'),'max_temp_directory_size':'190MB'})
def copy(c,query,dest,fmt='FORMAT PARQUET,COMPRESSION ZSTD'):
 tmp=dest.with_suffix(dest.suffix+'.tmp')
 c.execute(f'COPY ({query}) TO {Q(tmp)} ({fmt})'); tmp.replace(dest)
def patterns(a):
 return [a.parts,a.sec_facts,a.companyfacts,a.zalize_facts,a.finra,a.sync_short,a.defeatbeta,a.shares]
def signature(a, prepared=False):
 # Evidence is immutable by hash; file mtime/size detects input change cheaply
 # before resuming, with hashes of emitted checkpoints revalidated.
 fs=[p for pat in patterns(a) if pat for p in fglob(pat)]
 hs=hashlib.sha256((Path(__file__).read_bytes().split(b'def month(')[0] if prepared else Path(__file__).read_bytes()))
 for p in fs:
  t=Path(p); st=t.stat()
  hs.update(f'{t.name}\0{st.st_size}\0{st.st_mtime_ns}\n'.encode())
 return hs.hexdigest()
def normalize(a,sig):
 root=a.out
 mark=root/'prepared.json'
 expected=['statement_pack.parquet','sec_names.parquet','supplemental_points.parquet']
 if mark.exists():
  j=json.loads(mark.read_text())
  if j.get('signature')==sig and all((root/p).exists() and j['files'].get(p)==sha(root/p) for p in expected):
   return
 with connect(root,'1450MB') as c:
  tags=[f"({Q(metric)}, {periods}, {Q(unit)}, {Q(tag)}, {pri})" for metric,(periods,unit,txt) in METRICS.items() for pri,tag in enumerate(txt.split())]
  c.execute(f"""CREATE TABLE tagmap(metric,periods,units,tag,priority) AS SELECT * FROM (VALUES {','.join(tags)});
   CREATE VIEW raw AS SELECT * FROM read_parquet({paths(fglob(a.sec_facts))},union_by_name=true);
   CREATE TEMP TABLE values1 AS
   SELECT DISTINCT adsh,cik,form,financial_period_end,public_on,accepted_local,fact_period_end,m.metric,amount,
      CASE WHEN r.periods=4 THEN 'annual' WHEN r.periods=0 THEN 'snapshot' ELSE 'quarter' END cadence,m.priority
   FROM raw r JOIN tagmap m ON r.tag=m.tag AND (r.periods=m.periods OR (r.periods=4 AND m.periods=1)) AND
     (upper(r.units)=m.units OR (m.metric IN ('eps_basic','eps_diluted') AND upper(replace(r.units,' ','')) IN ('USD/SHARES','USD/SHARE')))
   WHERE cik>0 AND regexp_matches(form,'^10-[KQ](/A)?$') AND public_on>=financial_period_end
     AND public_on>=filed_on AND public_on>=accepted_local::date AND financial_period_end>=fact_period_end
     AND date_diff('day',fact_period_end,financial_period_end)<=390 AND lower(taxonomy_version) LIKE 'us-gaap/%'
     AND (r.periods<>4 OR form LIKE '10-K%')
     AND (r.periods<>0 OR fact_period_end=financial_period_end);
   CREATE TEMP TABLE facts AS SELECT adsh,cik,form,financial_period_end,public_on,accepted_local,fact_period_end,metric,cadence,
     cast(min(amount) AS DOUBLE) amount
   FROM values1
   QUALIFY min(priority) OVER(PARTITION BY adsh,fact_period_end,metric,cadence)=priority
   GROUP BY ALL HAVING count(distinct amount)=1;
   """.replace("FROM values1\n   QUALIFY min(priority) OVER(PARTITION BY adsh,fact_period_end,metric,cadence)=priority",
                "FROM (SELECT * FROM values1 QUALIFY min(priority) OVER(PARTITION BY adsh,fact_period_end,metric,cadence)=priority)"))
  comparisons="""CREATE TEMP TABLE comparables AS
       SELECT x.adsh,x.metric, 100.0*(x.amount-y.amount)/abs(y.amount) pct
       FROM facts x JOIN facts y ON x.adsh=y.adsh AND x.metric=y.metric AND x.cadence=y.cadence
         AND date_diff('day',y.fact_period_end,x.financial_period_end) BETWEEN 350 AND 380
       WHERE x.cadence='quarter' AND x.fact_period_end=x.financial_period_end
         AND x.metric IN ('revenue','eps_basic','eps_diluted') AND y.amount<>0
         AND (x.metric<>'revenue' OR y.amount>0)
       QUALIFY count(*) OVER(PARTITION BY x.adsh,x.metric)=1;
       """
  c.execute(comparisons)
  primary=', '.join(f"max(amount) FILTER(WHERE metric={Q(m)} AND cadence IN ('quarter','snapshot')) {I(m)}" for m in METRICS)
  annual=', '.join(f"max(amount) FILTER(WHERE metric={Q(m)} AND cadence='annual') a_{m}" for m in ANNUAL)
  copy(c,f"""WITH p AS (SELECT adsh,cik,form,financial_period_end period_end,public_on,accepted_local,{primary},{annual}
                       FROM facts WHERE fact_period_end=financial_period_end GROUP BY ALL),
    growth AS (SELECT adsh,max(pct) FILTER(WHERE metric='revenue') rev_growth,
      max(pct) FILTER(WHERE metric='eps_diluted') eps_dil_growth,
      max(pct) FILTER(WHERE metric='eps_basic') eps_basic_growth FROM comparables GROUP BY adsh)
    SELECT p.*,g.* EXCLUDE(adsh) FROM p LEFT JOIN growth g USING(adsh) ORDER BY cik,period_end,public_on,adsh""",root/'statement_pack.parquet')
  # Names are historical issuer filing names, not current brand names.
  copy(c,"""SELECT cik,public_on,max(name) company FROM raw WHERE name IS NOT NULL AND length(trim(name))>=3
      AND public_on>=greatest(filed_on,accepted_local::date) GROUP BY 1,2 HAVING count(distinct name)=1 ORDER BY cik,public_on""",root/'sec_names.parquet')
  sup=[]
  if a.companyfacts:
   # CompanyFacts evidence specifically verifies standalone duration only for stock metrics here.
   sup.append(f"""SELECT cik,period_end,public_on, 'companyfacts' src,
      CASE metric WHEN 'cash' THEN 'cash' WHEN 'debt_noncurrent' THEN 'long_term_debt'
       WHEN 'current_assets' THEN 'current_assets' WHEN 'current_liabilities' THEN 'current_liabilities' END metric,
      value::double amount FROM read_parquet({paths(fglob(a.companyfacts))})
      WHERE metric IN ('cash','debt_noncurrent','current_assets','current_liabilities')""")
  if a.zalize_facts:
   # No duration metadata on Zalize flows. Only known date-gated balance stocks are eligible,
   # and used exclusively if independently confirmed by identical USD same-period SEC number.
   z=f"""SELECT DISTINCT z.cik,z.statement_end period_end,z.public_on,'zalize_corroborated' src,
      CASE z.metric WHEN 'stockholders_equity' THEN 'equity' WHEN 'cash_and_equivalents' THEN 'cash' ELSE z.metric END metric,
      z.amount::double amount FROM read_parquet({paths(fglob(a.zalize_facts))}) z JOIN facts f
      ON z.cik=f.cik AND z.statement_end=f.fact_period_end AND z.public_on>=f.public_on
      AND f.cadence='snapshot' AND z.amount=f.amount AND f.metric=CASE z.metric WHEN 'stockholders_equity' THEN 'equity'
                  WHEN 'cash_and_equivalents' THEN 'cash' ELSE z.metric END
      WHERE z.metric IN ('assets','liabilities','stockholders_equity','cash_and_equivalents')"""
   sup.append(z)
  if not sup:
   sup=["SELECT NULL::BIGINT cik,NULL::DATE period_end,NULL::DATE public_on,NULL::VARCHAR src,NULL::VARCHAR metric,NULL::DOUBLE amount WHERE FALSE"]
  copy(c,f"""SELECT DISTINCT * FROM ({' UNION ALL '.join(sup)}) WHERE cik>0 AND amount IS NOT NULL
             AND isfinite(amount) AND period_end<=public_on ORDER BY cik,period_end,public_on,metric""",root/'supplemental_points.parquet')
  schemas={
   'statement_packs':c.execute(f"SELECT count(*) FROM read_parquet({Q(root/'statement_pack.parquet')})").fetchone()[0],
   'historical_names':c.execute(f"SELECT count(*) FROM read_parquet({Q(root/'sec_names.parquet')})").fetchone()[0],
   'corroborated_point_facts':c.execute(f"SELECT count(*) FROM read_parquet({Q(root/'supplemental_points.parquet')})").fetchone()[0]}
  print(schemas,flush=True)
  t=mark.with_suffix('.tmp');t.write_text(json.dumps({'signature':sig,'files':{p:sha(root/p) for p in expected},**schemas},indent=2)+'\n');t.replace(mark)
def month(a,sig,mo,ps):
 root=a.out; dest=root/'monthly'/f'{mo}.parquet'; rec=dest.with_suffix('.json')
 if rec.exists() and dest.exists():
  rr=json.loads(rec.read_text())
  if rr.get('sha256')==sha(dest) and rr.get('signature')==sig:return rr
 start=mo.replace('_','-')+'-01'; y,m=map(int,mo.split('_'));end=f'{y}-{m:02d}-{calendar.monthrange(y,m)[1]:02d}'
 with connect(root,'925MB') as c:
  c.read_parquet(ps,union_by_name=True).create_view('b')
  cols=set(x[0] for x in c.execute('DESCRIBE b').fetchall())
  raw=lambda n:'b.'+I(n) if n in cols else 'NULL'
  num=lambda n:f'try_cast({raw(n)} AS DOUBLE)'
  day=lambda n:f'try_cast({raw(n)} AS DATE)'
  def asof(n):return f'{day(n)}<b.trade_date'
  q=f"{asof('syncster_quarter_filed')} AND {asof('syncster_quarter_period_end')}"
  al=f"{asof('alphadojo_quarter_public_on')} AND {asof('alphadojo_quarter_report_period_end')} AND upper({raw('alphadojo_quarter_currency')}) IN ('USD','US DOLLAR','US DOLLARS')"
  yr=f"{asof('syncster_annual_filed')} AND {asof('syncster_annual_period_end')}"
  short=asof('short_interest_available_date')
  def val(n,cond):return f'CASE WHEN {cond} THEN {num(n)} END'
  vals=[f"CASE WHEN {q} THEN {num('syncster_quarter_'+j)}"+(f" WHEN {al} THEN {num('alphadojo_quarter_'+ALPHA[j])}" if j in ALPHA else "")+f" END {I('b_'+j)}" for j in METRICS]
  vals.extend(f"{val('syncster_annual_'+j,yr)} b_a_{j}" for j in ANNUAL)
  vals.extend(f"{val('syncster_quarter_'+j,q)} b_{j}" for j in ('current_ratio','gross_margin','operating_margin','net_margin','free_cash_flow'))
  c.execute(f"""CREATE TEMP TABLE base AS SELECT ticker,trade_date::date trade_date,
    CASE WHEN try_cast({raw('sec_cik')} AS BIGINT)>0 THEN try_cast({raw('sec_cik')} AS BIGINT) END cik,
    CASE WHEN regexp_full_match(trim({raw('isin')}),'[A-Z]{{2}}[A-Z0-9]{{9}}[0-9]') THEN trim({raw('isin')}) END isin,
    CASE WHEN {q} THEN {day('syncster_quarter_period_end')} WHEN {al} THEN {day('alphadojo_quarter_report_period_end')} END b_period,
    CASE WHEN {q} THEN {day('syncster_quarter_filed')} WHEN {al} THEN {day('alphadojo_quarter_public_on')} END b_public,
    CASE WHEN {yr} THEN {day('syncster_annual_period_end')} END b_annual,
    CASE WHEN {asof('accepted_at')} THEN {raw('sec_registrant_name')} END b_company,
    CASE WHEN {q} THEN {num('syncster_quarter_shares_outstanding')} END b_shares_out,
    {val('short_shares',short)} b_short,{val('short_interest_pct_shares_outstanding',short)} b_short_pct,
    {val('short_interest_age_days',short)} b_short_age,{day('short_interest_settlement_date')} b_settlement,
    {day('short_interest_available_date')} b_short_public,
    {num('sec_insider_purchases')} buy_count,{num('sec_insider_sales')} sell_count,
    {num('sec_insider_purchase_known_value')} buy_value,{num('sec_insider_sale_known_value')} sell_value,
    {num('sec_insider_purchases_without_value')} buy_unknown,{num('sec_insider_sales_without_value')} sell_unknown,
    {num('sec_insider_purchase_reported_shares')} buy_reported_shares,{num('sec_insider_sale_reported_shares')} sell_reported_shares,
    {','.join(vals)}
    FROM b""")
  count,uniq=c.execute('SELECT count(*),count(distinct(ticker,trade_date)) FROM base').fetchone()
  assert count==uniq and count>0,(mo,count,uniq)
  pack=Q(root/'statement_pack.parquet')
  c.execute(f"""CREATE TEMP TABLE statement AS
  SELECT * FROM read_parquet({pack}) WHERE public_on<DATE {Q(end)} AND period_end>=DATE {Q(start)}-INTERVAL '560 days'
  AND cik IN (SELECT cik FROM base WHERE cik IS NOT NULL);
  CREATE TEMP TABLE q_pack AS 
   SELECT * FROM statement
   WHERE revenue IS NOT NULL OR assets IS NOT NULL OR eps_diluted IS NOT NULL OR cash IS NOT NULL
   QUALIFY row_number() OVER(PARTITION BY cik,period_end,public_on ORDER BY accepted_local DESC,adsh DESC)=1;
  CREATE TEMP TABLE q_latest AS
   SELECT * EXCLUDE(latest_period,pick) FROM (
     SELECT *, max(period_end) OVER(PARTITION BY cik ORDER BY public_on RANGE UNBOUNDED PRECEDING) latest_period,
     row_number() OVER(PARTITION BY cik,public_on ORDER BY period_end DESC,accepted_local DESC,adsh DESC) pick
     FROM q_pack) WHERE period_end=latest_period AND pick=1;
  CREATE TEMP TABLE annual_latest AS
   SELECT * EXCLUDE(latest_period,pick) FROM (
     SELECT *, max(period_end) OVER(PARTITION BY cik ORDER BY public_on RANGE UNBOUNDED PRECEDING) latest_period,
     row_number() OVER(PARTITION BY cik,public_on ORDER BY period_end DESC,accepted_local DESC,adsh DESC) pick
     FROM statement WHERE form LIKE '10-K%' AND (a_revenue IS NOT NULL OR a_net_income IS NOT NULL OR a_eps_diluted IS NOT NULL OR a_operating_cash_flow IS NOT NULL))
    WHERE period_end=latest_period AND pick=1;
  CREATE TEMP TABLE annual_match AS SELECT * FROM statement WHERE form LIKE '10-K%'
   QUALIFY row_number() OVER(PARTITION BY cik,period_end,public_on ORDER BY accepted_local DESC,adsh DESC)=1;
  CREATE TEMP TABLE names AS SELECT * FROM read_parquet({Q(root/'sec_names.parquet')}) WHERE public_on<DATE {Q(end)}
   AND public_on>=DATE {Q(start)}-INTERVAL '550 days'
   AND cik IN (SELECT cik FROM base WHERE cik IS NOT NULL);""")
  c.execute(f"""CREATE TEMP TABLE supplement AS
    SELECT cik,period_end,public_on,
       max(amount) FILTER(WHERE metric='cash') cash,
       max(amount) FILTER(WHERE metric='long_term_debt') long_term_debt,
       max(amount) FILTER(WHERE metric='current_assets') current_assets,
       max(amount) FILTER(WHERE metric='current_liabilities') current_liabilities,
       max(amount) FILTER(WHERE metric='assets') assets,max(amount) FILTER(WHERE metric='equity') equity,
       max(amount) FILTER(WHERE metric='liabilities') liabilities
    FROM (SELECT * FROM read_parquet({Q(root/'supplemental_points.parquet')}) WHERE public_on<DATE {Q(end)}
          AND period_end>=DATE {Q(start)}-INTERVAL '200 days'
          QUALIFY count(distinct amount) OVER(PARTITION BY cik,period_end,public_on,metric)=1)
    GROUP BY ALL;""")
  fset=fglob(a.finra); sset=fglob(a.sync_short)
  c.execute(f"""CREATE TEMP VIEW fin AS SELECT * FROM read_parquet({paths(fset)},union_by_name=true)
    WHERE trade_date BETWEEN DATE {Q(start)} AND DATE {Q(end)} AND finra_settlement<finra_published_on
      AND finra_published_on<trade_date
    QUALIFY count(*) OVER(PARTITION BY ticker,trade_date)=1;
   CREATE TEMP VIEW sshort AS SELECT * FROM read_parquet({paths(sset)},union_by_name=true)
    WHERE trade_date BETWEEN DATE {Q(start)} AND DATE {Q(end)} AND syncster_interest_source_day<syncster_interest_public_day
      AND syncster_interest_public_day<trade_date
    QUALIFY count(*) OVER(PARTITION BY ticker,trade_date)=1;""")
  if a.shares:
   c.execute(f"""CREATE TEMP VIEW reported_shares AS SELECT p.ticker,p.trade_date,p.sec_corroborated_shares sh
    FROM read_parquet({paths(fglob(a.shares))},union_by_name=true) p
    WHERE p.trade_date BETWEEN DATE {Q(start)} AND DATE {Q(end)} AND p.sec_filed_on<p.trade_date
      AND date_diff('day',p.sec_filed_on,p.trade_date)<=140
      AND p.sec_corroborated_shares>0 AND isfinite(p.sec_corroborated_shares)
      AND round(p.sec_corroborated_shares)=p.sec_corroborated_shares
      AND p.shares_date_uncertain IS FALSE AND p.shares_uses_later_anchor IS FALSE
    QUALIFY count(*) OVER(PARTITION BY p.ticker,p.trade_date)=1""")
  else:
   c.execute('CREATE TEMP VIEW reported_shares AS SELECT NULL::VARCHAR ticker,NULL::DATE trade_date,NULL::DOUBLE sh WHERE FALSE')
  def li(k):return f"CASE WHEN j.b_period IS NOT NULL THEN j.q_{k} WHEN j.l_end IS NOT NULL THEN j.l_{k} END"
  suppl={'cash','long_term_debt','current_assets','current_liabilities','assets','equity','liabilities'}
  eligible=", ".join(f"coalesce({li(x)}"+(f",s.{x}" if x in suppl else "")+f") f_{x}" for x in METRICS)
  def period(j,t):return f'CASE WHEN date_diff(\'day\',{j}.period_end,b.trade_date) BETWEEN 1 AND {t} THEN {j}.period_end END'
  qa_cols=', '.join(f'{q_name}.{I(x)} {pref}{x}' for q_name,pref in [('l','l_')] for x in METRICS.keys()|{'rev_growth','eps_dil_growth','eps_basic_growth'})
  aa_cols=', '.join(f"CASE WHEN b.b_annual IS NOT NULL AND date_diff('day',am.period_end,b.trade_date)<=548 THEN am.a_{x} WHEN b.b_annual IS NULL AND date_diff('day',ay.period_end,b.trade_date)<=548 THEN ay.a_{x} END AS f_a_{x}" for x in ANNUAL)
  c.execute(f"""CREATE TEMP TABLE step1 AS SELECT b.*,
     {','.join('q.'+I(x)+' q_'+x for x in METRICS.keys()|{'rev_growth','eps_dil_growth','eps_basic_growth'})},
     q.public_on q_public
   FROM base b ASOF LEFT JOIN q_pack q ON b.cik=q.cik AND b.b_period=q.period_end AND b.trade_date>q.public_on;
   DROP TABLE base;
   CREATE TEMP TABLE step2 AS SELECT b.*,
     {period('l',180)} l_end,l.public_on l_public,{qa_cols},
     coalesce(b.b_period,{period('l',180)}) effective_period
   FROM step1 b ASOF LEFT JOIN q_latest l ON b.cik=l.cik AND b.trade_date>l.public_on;
   DROP TABLE step1;
   CREATE TEMP TABLE step3 AS SELECT b.*, {aa_cols}
   FROM step2 b ASOF LEFT JOIN annual_match am ON b.cik=am.cik AND b.b_annual=am.period_end AND b.trade_date>am.public_on
   ASOF LEFT JOIN annual_latest ay ON b.cik=ay.cik AND b.trade_date>ay.public_on;
   DROP TABLE step2;
   CREATE TEMP TABLE joined AS SELECT b.*,
     CASE WHEN date_diff('day',n.public_on,b.trade_date)<=550 THEN n.company END f_company,
     f.finra_fill_short_shares f_fin_short,f.finra_fill_days_to_cover f_fin_dtc,f.finra_settlement f_fin_settle,
     f.finra_published_on f_fin_public, f.finra_short_interest_change_pct f_fin_change,
     f.finra_short_report_avg_daily_volume f_fin_avg, rs.sh f_shares_out,
     s.fill_short_shares f_syn_short,s.fill_days_to_cover f_syn_dtc,
     s.syncster_interest_source_day f_syn_settle,s.syncster_interest_public_day f_syn_public,
     s.fill_avg_daily_volume f_syn_avg,
     s.short_interest_pct_shares_outstanding f_syn_pct,
     s.syncster_shares_filed_day f_syn_shares_filed
   FROM step3 b
   ASOF LEFT JOIN names n ON b.cik=n.cik AND b.trade_date>n.public_on
   LEFT JOIN fin f ON b.ticker=f.ticker AND b.trade_date=f.trade_date
   LEFT JOIN sshort s ON b.ticker=s.ticker AND b.trade_date=s.trade_date
   LEFT JOIN reported_shares rs ON b.ticker=rs.ticker AND b.trade_date=rs.trade_date;
   DROP TABLE step3;
   CREATE TEMP TABLE inputs AS SELECT j.*, {eligible}
   FROM joined j ASOF LEFT JOIN supplement s ON j.cik=s.cik AND j.effective_period=s.period_end AND j.trade_date>s.public_on;
   DROP TABLE joined;
   """)
  base_existing=", ".join(f'coalesce(b_{x},f_{x}) {I(x)}' for x in METRICS)
  c.execute(f"""CREATE TEMP VIEW formulas AS SELECT *,{base_existing},
     coalesce(b_operating_cash_flow,f_operating_cash_flow) ocf,
     CASE WHEN coalesce(b_capex,f_capex)>=0 THEN coalesce(b_capex,f_capex) END capex_expense,
     CASE WHEN b_short IS NOT NULL THEN b_settlement WHEN f_fin_short IS NOT NULL THEN f_fin_settle
          WHEN f_syn_short IS NOT NULL THEN f_syn_settle END selected_settle,
     coalesce(b_short,f_fin_short,f_syn_short) selected_short
     FROM inputs""")
  qout={f'quarter_{x}':f'CASE WHEN b_{x} IS NULL THEN f_{x} END' for x in METRICS if x not in ('current_long_term_debt','short_term_borrowings')}
  qout.update({f'annual_{x}':f'CASE WHEN b_a_{x} IS NULL THEN f_a_{x} END' for x in ANNUAL})
  qout.update({x:f'CASE WHEN b_{x.removeprefix("quarter_")} IS NULL THEN {d} END' if x in ('quarter_free_cash_flow','quarter_current_ratio','quarter_gross_margin','quarter_operating_margin','quarter_net_margin') else d for x,d in DERIV.items()})
  qout.update({
   'company':'CASE WHEN b_company IS NULL THEN f_company END',
   'shares_outstanding':'CASE WHEN b_shares_out IS NULL THEN f_shares_out END',
   'historical_isin':'isin',
   'historical_sec_cik':'cik',
   'quarter_end':'CASE WHEN b_period IS NULL THEN l_end END',
   'quarter_public_date':'CASE WHEN b_period IS NULL AND l_end IS NOT NULL THEN l_public END',
   'quarterly_revenue_yoy':li('rev_growth').replace('j.',''),
   'quarter_eps_diluted_yoy_pct':li('eps_dil_growth').replace('j.',''),
   'quarter_eps_basic_yoy_pct':li('eps_basic_growth').replace('j.',''),
   'net_reported_insider_shares':'''CASE WHEN coalesce(buy_count,0)+coalesce(sell_count,0)>0
     AND (coalesce(buy_count,0)=0 OR (buy_count=1 AND buy_reported_shares IS NOT NULL))
     AND (coalesce(sell_count,0)=0 OR (sell_count=1 AND sell_reported_shares IS NOT NULL))
     THEN coalesce(buy_reported_shares,0)-coalesce(sell_reported_shares,0) END''',
   'net_reported_insider_value_usd':'''CASE WHEN coalesce(buy_count,0)+coalesce(sell_count,0)>0
     AND (coalesce(buy_count,0)=0 OR buy_value IS NOT NULL AND buy_unknown=0)
     AND (coalesce(sell_count,0)=0 OR sell_value IS NOT NULL AND sell_unknown=0)
     THEN coalesce(buy_value,0)-coalesce(sell_value,0) END''',
   'short_interest_shares':'CASE WHEN b_short IS NULL THEN selected_short END',
   'short_interest_pct_shares':'CASE WHEN b_short_pct IS NULL AND selected_short=f_syn_short AND selected_settle=f_syn_settle AND f_syn_shares_filed<trade_date THEN f_syn_pct END',
   'short_interest_age_days':'CASE WHEN b_short_age IS NULL AND selected_short IS NOT NULL THEN date_diff(\'day\',selected_settle,trade_date) END',
   'short_interest_change_pct':'CASE WHEN selected_settle=f_fin_settle AND (f_fin_short IS NULL OR selected_short=f_fin_short) THEN f_fin_change END',
   'short_interest_days_to_cover':'''CASE WHEN selected_short IS NOT NULL AND selected_settle=f_fin_settle AND selected_short=f_fin_short
    THEN coalesce(f_fin_dtc,selected_short/nullif(f_fin_avg,0))
    WHEN selected_short IS NOT NULL AND selected_settle=f_syn_settle AND selected_short=f_syn_short
    THEN coalesce(f_syn_dtc,selected_short/nullif(f_syn_avg,0)) END''',
  })
  # Only confirmed reduction in share count, EPS or operating cash was intended by the corresponding input. Do not coalesce market cap.
  qout={k:v.replace('ocf - capex','ocf - capex_expense').replace('ocf-capex','ocf-capex_expense') for k,v in qout.items()}
  types={k:'DOUBLE' for k in qout}
  types.update(company='VARCHAR',historical_isin='VARCHAR',historical_sec_cik='BIGINT',quarter_end='DATE',quarter_public_date='DATE')
  projections=[]
  for k,v in qout.items():
   if len(k)>90 or k.startswith('market_cap'):raise ValueError(k)
   projections.append(f'CASE WHEN isfinite(try_cast(({v}) AS DOUBLE)) THEN try_cast(({v}) AS DOUBLE) END AS {I(k)}' if types[k]=='DOUBLE' else f'try_cast(({v}) AS {types[k]}) AS {I(k)}')
  query=f'SELECT ticker,trade_date,{",".join(projections)} FROM formulas'
  c.execute('CREATE TEMP TABLE result AS '+query)
  assert c.execute('SELECT count(*), count(distinct(ticker,trade_date)), count(*) FILTER(WHERE quarter_public_date>=trade_date OR quarter_end>=trade_date) FROM result').fetchone()==(count,count,0)
  valid=c.execute("""SELECT count(*) FILTER(WHERE b_short_age IS NOT NULL),count(*) FILTER(WHERE b_short IS NOT NULL),
     count(*) FILTER(WHERE b_short_pct IS NOT NULL),count(*) FILTER(WHERE b_short_age IS NOT NULL AND b_short IS NULL),
     count(*) FILTER(WHERE b_short_age IS NOT NULL AND b_short_pct IS NULL),
     count(*) FILTER(WHERE b_short_age IS NOT NULL AND b_short IS NOT NULL AND b_short_pct IS NULL)
     FROM formulas""").fetchone()
  counts=c.execute('SELECT '+','.join('count('+I(k)+')' for k in qout)+' FROM result').fetchone()
  copy(c,'SELECT * FROM result ORDER BY trade_date,ticker',dest)
  rr=dict(signature=sig,month=mo,rows=count,sha256=sha(dest),counts=dict(zip(qout,counts)),short_interest_diagnostics=dict(zip(['age_populated','shares_populated','pct_populated','age_without_shares','age_without_pct','age_and_shares_without_pct'],valid)))
  rt=rec.with_suffix('.tmp');rt.write_text(json.dumps(rr,indent=2)+'\n');rt.replace(rec)
  return rr
def main():
 p=argparse.ArgumentParser(description=__doc__)
 for x in ['out','parts','sec-facts','finra','sync-short']:
  p.add_argument('--'+x,required=True)
 for x in ['companyfacts','zalize-facts','defeatbeta','shares']:
  p.add_argument('--'+x)
 p.add_argument('--workers',type=int,default=4);p.add_argument('--month');a=p.parse_args()
 a.out=Path(a.out).resolve()
 (a.out/'monthly').mkdir(parents=True,exist_ok=True)
 assert 1<=a.workers<=8
 sig=signature(a); normalize(a,signature(a,prepared=True))
 by={}
 for pth in fglob(a.parts):
  mt=re.fullmatch(r'Year[1-6]_(\d{4}_\d{2})\.parquet',Path(pth).name)
  if mt and (a.month is None or a.month==mt[1]):by.setdefault(mt[1],[]).append(pth)
 assert by
 done=[]
 pending=list(sorted(by))
 n=a.workers
 for attempt in range(3):
  retry=[]
  with ThreadPoolExecutor(max_workers=n) as pool:
   jobs={pool.submit(month,a,sig,k,by[k]):k for k in pending}
   for donejob in as_completed(jobs):
    k=jobs[donejob]
    try:
     j=donejob.result();done.append(j);print(k,j['rows'],sum(j['counts'].values()),flush=True)
    except Exception as exc:
     retry.append(k); print('Retryable processing error',k,type(exc).__name__,str(exc)[:300],flush=True)
  pending=retry
  if not pending:break
  n=max(1,n//2);time.sleep(2**attempt)
 if pending:raise RuntimeError('Failed to complete months: '+','.join(sorted(pending)))
 keys=done[0]['counts']
 stats={k:sum(j['counts'][k] for j in done) for k in keys}
 short={k:sum(j['short_interest_diagnostics'][k] for j in done) for k in done[0]['short_interest_diagnostics']}
 report={'rows':sum(j['rows'] for j in done),'months':len(done),'columns':stats,'short_interest_diagnostics':short,
    'sources':{'statements':'SEC standardized as-filed 10-Q and 10-K; same-period joins; annual and quarterly separate',
      'growth':'SEC current and prior year quarter values in same filing; comparative EPS shares split basis aligned within that filing',
      'short':'FINRA published date/settlement, validated Syncster source; no zero imputation',
      'supplemental':'same reporting period verified CompanyFacts and SEC-unit-confirmed Zalize balances only',
      'defeatbeta':'separate integrated overlay evaluated for timing; ticker-date snapshot lacks exact reporting period and publication date, so not merged blindly',
      'insider':'original published SEC Forms 3/4/5 integrated daily overlay; net dollar values only when no missing consideration',
      'ownership':'existing security-matched 13F partial values preserved, not crossed into ownership percent',
      'alpha_syncster':'existing dated AlphaDojo USD and Syncster package form the base; only validated same-period additions',
      'company':'issuer SEC registrant names and original ISIN/CIK, no snapshot backfill for unknown sector/industry'}}
 dest=a.out/('sample_'+a.month+'.json' if a.month else 'audit.json')
 dest.write_text(json.dumps(report,indent=2)+'\n')
 print(json.dumps(report),flush=True)
if __name__=='__main__':main()
