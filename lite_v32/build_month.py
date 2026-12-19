"""Convert a calendar month of pinned master projections to an auditable Lite view."""
import argparse,calendar,csv,datetime as dt,hashlib,json,re
from pathlib import Path
import duckdb

IDENT={'ticker','trade_date','release_partition'}
PRICE='open high low close'.split()
TECH='return_1d return_5d return_21d return_63d return_126d return_252d rsi_14_wilder atr_pct macd_histogram adx_14 sma_20 sma_50 sma_200 volatility_20 relative_strength_21d relative_strength_63d beta_252_vs_qqq'.split()
VOLUME='volume dollar_volume relative_volume avg_volume_prior_20 avg_volume_prior_50 avg_dollar_volume_prior_20'.split()
QUARTER='assets equity liabilities current_assets current_liabilities cash long_term_debt revenue gross_profit operating_income net_income eps_basic eps_diluted operating_cash_flow investing_cash_flow financing_cash_flow free_cash_flow capex current_ratio quick_ratio gross_margin operating_margin net_margin'.split()
ANNUAL='revenue net_income operating_cash_flow eps_diluted'.split()
def q(x):return "'"+str(x).replace("'","''")+"'"
def sha(p):
 with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()

def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--caps',type=Path);p.add_argument('--month',required=True);p.add_argument('--index',type=Path,required=True)
 p.add_argument('--parts',type=Path,required=True);p.add_argument('--events',type=Path);p.add_argument('--structured',type=Path);p.add_argument('--out',type=Path,required=True);p.add_argument('--sample',action='store_true');a=p.parse_args()
 first=dt.date.fromisoformat(a.month+'-01'); prev=(first-dt.timedelta(days=1)).strftime('%Y_%m')
 assert re.fullmatch(r'\d{4}-\d{2}',a.month)
 m=json.loads(a.index.read_text()); wanted=[c for c in m['partitions'] if c['partition'].endswith(a.month.replace('-','_'))]
 prior=[c for c in m['partitions'] if c['partition'].endswith(prev)]
 assert wanted
 a.out.mkdir(parents=True,exist_ok=True)
 c=duckdb.connect(config={'threads':1,'memory_limit':'750MB','preserve_insertion_order':False,'temp_directory':str(a.out/f'spill_{a.month}')})
 parts=[]
 for part in wanted+prior:
  f=a.parts/(part['partition']+'.parquet')
  chk=json.loads(f.with_suffix('.json').read_text())
  assert chk['source_sha']==part['sha256'] and sha(f)==chk['sha256']
  parts.append(str(f))
 rb=c.read_parquet(parts,union_by_name=True); rb.create_view('base')
 cols=set(rb.columns)
 fieldmap={}
 def raw(n):return '"'+n+'"' if n in cols else 'NULL'
 def n(nm):return f'try_cast({raw(nm)} as double)'
 def day(n):return f'try_cast({raw(n)} as date)'
 def track(alias,expr,inputs,rule):
  fieldmap[alias]={'inputs':list(inputs),'rule':rule};return expr+' AS "'+alias+'"'
 def direct(name,inputs=None,rule='Original historical metric; not coalesced across definitions'):
  candidates=inputs or [name];actual=[raw(x) for x in candidates if x in cols]
  return track(name,'coalesce('+','.join(actual)+')' if len(actual)>1 else actual[0] if actual else 'NULL',candidates,rule)
 def expr_min(nm):return 'CASE WHEN isfinite('+n(nm)+') AND '+n(nm)+'>0 THEN '+n(nm)+' END'
 strict=['strict_market_cap_with_syncster','strict_market_cap_with_defeatbeta','strict_market_cap']
 verified='coalesce('+','.join(map(expr_min,strict))+')'
 orig=expr_min('best_market_cap_with_syncster') if 'best_market_cap_with_syncster' in cols else expr_min('best_market_cap')
 opt=f"""CASE WHEN {raw('best_market_cap_uses_later_data')} IS FALSE AND {raw('best_market_cap_timing')} IN ('Earlier historical observation','Earlier regulatory share disclosure','Same trading date supplied by source') THEN {expr_min('best_market_cap')} END"""
 c.execute(f"""CREATE TEMP TABLE market_ref AS
 SELECT ticker,trade_date::date d,upper(nullif(trim({raw('isin')}),'')) id,
 {raw('price_basis')} basis,{expr_min('close')} px,{verified} verified,{opt} estimate,{orig} original_cap
 FROM base""")
 c.execute(f"""CREATE TEMP TABLE caps AS
 WITH anchors AS (SELECT ticker,id,d,verified,px,basis FROM market_ref WHERE verified IS NOT NULL AND px>0 AND id IS NOT NULL AND basis IS NOT NULL),
 joined AS (
 SELECT f.ticker,f.d,f.verified,f.estimate,f.original_cap,a.d anchor_date,
 CASE WHEN f.d>a.d AND f.d-a.d<=14 AND f.px>0 AND f.px/a.px BETWEEN 0.5 AND 2
      THEN a.verified*f.px/a.px END AS recent_estimate
 FROM (SELECT * FROM market_ref WHERE date_trunc('month',d)=DATE '{first}') f
 ASOF LEFT JOIN anchors a ON f.ticker=a.ticker AND f.id=a.id AND f.basis=a.basis AND f.d>=a.d)
 SELECT *,coalesce(verified,estimate,recent_estimate) cap,
 CASE WHEN verified IS NOT NULL THEN 'verified' WHEN estimate IS NOT NULL THEN 'historical_estimate' WHEN recent_estimate IS NOT NULL THEN 'recent_cap_price_ratio_estimate' ELSE 'unresolved' END quality
 FROM joined""")
 if a.caps:
  c.read_parquet(str(a.caps)).create_view('expanded_cap')
  expected=sum(x['rows'] for x in wanted)
  assert c.execute("""SELECT count(*), count(DISTINCT (e.ticker,e.trade_date)),count(*) FILTER (WHERE c.verified IS NOT NULL AND (e.cap IS DISTINCT FROM c.verified OR e.quality<>'verified'))
    FROM caps c JOIN expanded_cap e ON e.ticker=c.ticker AND e.trade_date=c.d""").fetchone()==(expected,expected,0)
  assert c.execute("SELECT count(*) FROM expanded_cap").fetchone()[0]==expected
  c.execute("""CREATE TEMP TABLE cap_revised AS SELECT c.ticker,c.d,c.original_cap,e.cap,e.quality
    FROM caps c JOIN expanded_cap e ON e.ticker=c.ticker AND e.trade_date=c.d""")
  c.execute("DROP TABLE caps")
  c.execute("ALTER TABLE cap_revised RENAME TO caps")
 dategate=lambda col:day(col)+' < trade_date'
 quarterly=dategate('syncster_quarter_filed')+' AND '+dategate('syncster_quarter_period_end')
 alpha=dategate('alphadojo_quarter_public_on')+' AND '+dategate('alphadojo_quarter_report_period_end')+f" AND upper({raw('alphadojo_quarter_currency')}) IN ('USD','US DOLLAR','US DOLLARS')"
 annual=dategate('syncster_annual_filed')+' AND '+dategate('syncster_annual_period_end')
 begin=[
  direct('ticker'),direct('trade_date'),
  track('company',f"CASE WHEN {dategate('accepted_at')} THEN {raw('sec_registrant_name')} END",['accepted_at','sec_registrant_name'],'Issuer name released before session; otherwise blank'),
  direct('exchange'), direct('sector'),direct('industry'),
  track('market_cap','cp.cap',strict+['best_market_cap','best_market_cap_uses_later_data','best_market_cap_timing','close','price_basis','isin'],('Verified first; otherwise existing estimates or continuous ticker episode interpolation and nearest anchors, which can use later evidence' if a.caps else 'Verified historical cap; explicitly causal existing estimates; finally prior verified cap scaled by same-basis close within 14 days for same ISIN')),
  track('market_cap_category',"CASE WHEN cp.cap IS NULL THEN 'Unresolved' WHEN cp.cap<50000000 THEN 'Nano' WHEN cp.cap<300000000 THEN 'Micro' WHEN cp.cap<2000000000 THEN 'Small' WHEN cp.cap<10000000000 THEN 'Mid' WHEN cp.cap<200000000000 THEN 'Large' ELSE 'Mega' END",strict,'USD bands. Unresolved saved separately, never forced into a group'),
  track('market_cap_quality','cp.quality',strict,('Verified, dated estimate, timing unverified, interpolation with later evidence, earlier or later anchor, issuer size estimate, or unresolved' if a.caps else 'Verified, prior estimate, or unresolved')),
  track('shares_outstanding',f"CASE WHEN {quarterly} THEN {raw('syncster_quarter_shares_outstanding')} END",['syncster_quarter_shares_outstanding','syncster_quarter_filed'],'Reported point in time shares, not weighted average shares'),
  track('float_shares', 'NULL',[], 'No equivalent float source with verified historical availability; not inferred from shares')
 ]
 # Do not expose retrospectively split-scaled absolute market levels as historical signal inputs.
 safe=f"{raw('price_basis')} IN ('raw_unadjusted','unadjusted','raw')"
 begin += [track(x,f"CASE WHEN {safe} THEN {raw(x)} END",[x,'price_basis'],'Absolute historical price only if proved raw and unadjusted') for x in PRICE]
 begin += [direct(x) if x not in ('dollar_volume','avg_dollar_volume_prior_20') else track(x,f"CASE WHEN {safe} THEN {raw(x)} END",[x,'price_basis'],'Withheld where prices may be retrospectively scaled') for x in VOLUME]
 for x in TECH:
  if x in {'sma_20','sma_50','sma_200'}:
   begin.append(track(x+'_distance_pct',f"100*({n('close')}/nullif({n(x)},0)-1)",[x,'close'],'Dimensionless same-basis distance from moving average'))
  elif x=='macd_histogram':
   begin.append(track('macd_histogram_pct_close',f"100*{n(x)}/nullif({n('close')},0)",[x,'close'],'Scale-normalized MACD histogram'))
  else:begin.append(direct(x))
 begin.extend([
  track('quarter_public_date',f"CASE WHEN {quarterly} THEN {day('syncster_quarter_filed')} WHEN {alpha} THEN {day('alphadojo_quarter_public_on')} END",['syncster_quarter_filed','alphadojo_quarter_public_on'],'Before signal date'),
  track('quarter_end',f"CASE WHEN {quarterly} THEN {day('syncster_quarter_period_end')} WHEN {alpha} THEN {day('alphadojo_quarter_report_period_end')} END",['syncster_quarter_period_end','alphadojo_quarter_report_period_end'],'Period, not publication'),
 ])
 ap={'revenue':'total_operating_revenue','gross_profit':'gross_profit_amount','eps_basic':'eps_basic','eps_diluted':'eps_diluted'}
 for x in QUARTER:
  s='syncster_quarter_'+x; alt='alphadojo_quarter_'+ap[x] if x in ap else None
  fallback=f" WHEN {alpha} THEN {n(alt)}" if alt else ''
  begin.append(track('quarter_'+x,f"CASE WHEN {quarterly} THEN {n(s)}{fallback} END",[s]+([alt] if alt else []),'Same dated reporting package; USD standalone quarter, not annual/YTD. Alpha fallback only for equivalent USD quarter concepts'))
 begin += [track('annual_'+x,f"CASE WHEN {annual} THEN {n('syncster_annual_'+x)} END",['syncster_annual_'+x,'syncster_annual_filed'],'Dated annual SEC data preserved separately') for x in ANNUAL]
 for x in ('cash','debt_noncurrent'):
  v=f'companyfacts_{x}_usd';d=f'companyfacts_{x}_public_on'
  begin.append(track('recent_reported_'+x,f"CASE WHEN {dategate(d)} THEN {n(v)} END",[v,d],'Dated distinct SEC fact; not merged with mismatched quarter measures'))
 short=dategate('short_interest_available_date')
 inst=dategate('sec13f_latest_available_filing_date')
 for output,source,g in [('short_interest_shares','short_shares',short),('short_interest_pct_shares','short_interest_pct_shares_outstanding',short),('short_interest_age_days','short_interest_age_days',short),('short_volume_ratio','short_volume_ratio',dategate('short_volume_source_date')),('reported_fund_holding_shares_partial','sec13f_reported_shares_partial',inst),('reported_fund_holding_value_usd_partial','sec13f_reported_holding_value_usd_partial',inst)]:
  begin.append(track(output,f'CASE WHEN {g} THEN {n(source)} END',[source],'Published earlier; a missing record is not zero. 13F partial holdings are not ownership percentage.'))
 for x in ('sec_insider_purchases','sec_insider_sales','sec_insider_purchase_known_value','sec_insider_sale_known_value','alea_potential_dilution_filings_30d'):
  begin.append(direct(x,rule='Existing point-in-time SEC overlay; filings and proposed sales are not executed trades'))
 begin += [direct('quarterly_revenue_yoy', ['alphadojo_quarter_total_operating_rev_yoy'],'Only historically published growth; uses AlphaDojo percentage definitions')]
 # Point-in-time gate for the growth metric.
 begin[-1]=track('quarterly_revenue_yoy',f"CASE WHEN {alpha} THEN {n('alphadojo_quarter_total_operating_rev_yoy')} END",['alphadojo_quarter_total_operating_rev_yoy','alphadojo_quarter_public_on'],'Stock issuer USD publication known first')
 if a.events is not None:
  rr=c.read_parquet(str(a.events));rr.create_view('archive_events')
  if a.structured:
   c.read_parquet(str(a.structured)).create_view('structured')
   c.execute("""CREATE TEMP VIEW ev AS
   WITH combined AS (
    SELECT ticker,trade_date,events,coalesce(major_count,0) major_count,coalesce(ordinary_count,0) ordinary_count,
     coalesce(dropped_count,0) dropped_count,0 priority FROM archive_events
    UNION ALL SELECT ticker,trade_date,structured_events,structured_count,0,0,1 FROM structured
   ), totals AS (
     SELECT ticker,trade_date,sum(major_count) major_count,sum(ordinary_count) ordinary_count,sum(dropped_count) dropped_count
     FROM combined GROUP BY 1,2
   ), flat AS (
    SELECT ticker,trade_date,try_cast(j.value->>'date' AS date) pub,j.value->>'category' category,
     trim(regexp_replace(j.value->>'headline','https?://[^[:space:]]+','','g')) headline,priority
    FROM combined,json_each(try_cast(events AS JSON)) j
   ), unique_events AS (
    SELECT ticker,trade_date,pub,category,headline,priority,row_number() OVER
      (PARTITION BY ticker,trade_date,pub,trim(regexp_replace(lower(headline),'[^a-z0-9]+',' ','g')) ORDER BY priority DESC,category) r
    FROM flat WHERE pub IS NOT NULL AND pub<trade_date AND nullif(headline,'') IS NOT NULL
   ), merged AS (
    SELECT ticker,trade_date,cast(to_json(list(struct_pack(date:=pub,category:=category,headline:=headline)
                        ORDER BY pub,category,headline)) AS VARCHAR) events,
        count(*) FILTER(WHERE priority=1 OR category IN ('major_candidate','negative_candidate')) major_count,
        count(*) FILTER(WHERE priority=0 AND category NOT IN ('major_candidate','negative_candidate')) ordinary_count
    FROM unique_events WHERE r=1 GROUP BY 1,2
   )
   SELECT t.ticker,t.trade_date,t.dropped_count,m.events,m.major_count,m.ordinary_count FROM totals t LEFT JOIN merged m USING(ticker,trade_date)
   """)
  else:
   c.execute("CREATE TEMP VIEW ev AS SELECT * FROM archive_events")
  assert c.execute("SELECT count(*)=count(distinct(ticker,trade_date)) FROM ev").fetchone()[0]
  assert c.execute("SELECT count(*) FROM ev WHERE ordinary_count>20 OR regexp_matches(coalesce(events,''),'https?://')").fetchone()[0]==0
  assert c.execute("SELECT count(*) FROM ev,json_each(try_cast(events AS JSON)) j WHERE try_cast(j.value->>'date' AS date) >= trade_date OR try_cast(j.value->>'date' AS date) IS NULL").fetchone()[0]==0
  ej='LEFT JOIN ev ON base.ticker=ev.ticker AND base.trade_date=ev.trade_date'
  begin += [track(x,'ev.'+x,[],'Eligible event archive. Null means no covered event recorded, not proof of no news') for x in ('events','major_count','ordinary_count','dropped_count')]
 elif a.sample:
  ej=''
  begin += [track(x,'NULL',[],'Sample only: event inputs omitted') for x in ('events','major_count','ordinary_count','dropped_count')]
 else:raise ValueError('Final build requires verified event inputs')
 old=[]
 for i,(field,spec) in enumerate(fieldmap.items()):
  if field.startswith(('major_count','ordinary_count','dropped_count')): value='NULL'
  elif field=='events':value=raw('latest_news_title')
  elif field.startswith('market_cap'):value='cp.original_cap'
  else:value=next((raw(x) for x in spec['inputs'] if x in cols),'NULL')
  old.append(f'{value} AS __before_{i}')
 relq=f"""SELECT {','.join(begin)}, cp.original_cap AS __before_cap,{','.join(old)}
 FROM base JOIN caps cp ON base.ticker=cp.ticker AND base.trade_date=cp.d {ej}
 WHERE date_trunc('month',base.trade_date)=DATE '{first}'"""
 # Qualify source identifiers which may also exist on the event/cap joins.
 relq=re.sub(r'(?<!\.)"(ticker|trade_date)"', lambda m: 'base.'+m[0] if not relq[max(0,m.start()-4):m.start()].endswith(' AS ') else m[0],relq)
 relq=re.sub(r'(?<![\w.])trade_date(?![\w"])','base.trade_date',relq)
 c.execute('CREATE TEMP TABLE lite AS '+relq)
 rows,uniq=c.execute('select count(*),count(distinct(ticker,trade_date)) from lite').fetchone()
 assert rows==uniq==sum(x['rows'] for x in wanted),(rows,uniq,wanted)
 totals=[]
 for group,cond in [('Nano_Mid',"IN ('Nano','Micro','Small','Mid')"),('Large_Mega',"IN ('Large','Mega')"),('Unresolved',"='Unresolved'")]:
  where='market_cap_category '+cond
  size=c.execute(f'SELECT count(*) FROM lite WHERE {where}').fetchone()[0]
  dest=a.out/f'{first:%Y_%m}_{group}.csv'
  if group=='Unresolved' and size==0:continue
  tmp=dest.with_suffix('.tmp')
  c.execute(f"""COPY(SELECT {','.join(chr(34)+x+chr(34) for x in fieldmap)} FROM lite WHERE {where} ORDER BY trade_date,ticker) TO ? (HEADER true, NULL '', DELIMITER ',')""",[str(tmp)])
  check=c.execute("select count(*), count(distinct(ticker,trade_date)) from read_csv(?,header=true,all_varchar=true)",[str(tmp)]).fetchone()
  assert check==(size,size),(check,size,group)
  tmp.replace(dest)
  totals.append({'file':dest.name,'rows':size,'size':dest.stat().st_size,'sha256':sha(dest)})
 assert sum(x['rows'] for x in totals)==rows
 fields=list(fieldmap)
 metrics=','.join('count("'+f+'") AS "'+f+'"' for f in fields)
 groups=c.execute(f"""select market_cap_category,market_cap_quality,count(*) rows,count(__before_cap) earlier_cap,
  {metrics},{','.join(f'count(__before_{i})' for i in range(len(fields)))} from lite group by 1,2 order by 1,2""").fetchall()
 receipt={'month':a.month,'map':fieldmap,'totals':totals,'rows':rows,'coverage_columns':['market_cap_category','market_cap_quality','rows','earlier_cap']+fields+['before__'+x for x in fields],'coverage':groups,
 'index_pins':[x['sha256'] for x in wanted], 'sample_only':a.sample}
 (a.out/f'{first:%Y_%m}.receipt.json').write_text(json.dumps(receipt,default=str)+'\n')
 print(a.month,rows,len(fields),[(x['file'],x['rows']) for x in totals],flush=True)
if __name__=='__main__':main()
