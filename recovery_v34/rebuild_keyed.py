"""Rebuild the draft by explicit ticker/date and historical issuer. One physical write, original immutable."""
import pathlib,json,hashlib,argparse,collections,datetime as dt,decimal,gc
import duckdb,pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
R=pathlib.Path(__file__).parent
ap=argparse.ArgumentParser();ap.add_argument('source');ap.add_argument('--config',required=True);ap.add_argument('--pins',required=True);ap.add_argument('--out',required=True);a=ap.parse_args()
src=pathlib.Path(a.source);dest=pathlib.Path(a.out);dest.mkdir(exist_ok=True,parents=True)
def sha(f):
 with open(f,'rb') as s:return hashlib.file_digest(s,'sha256').hexdigest()
config=json.loads(pathlib.Path(a.config).read_text())
def evidence(name):
 item=config[name];f=pathlib.Path(item['path']);assert sha(f)==item['sha256'],name;return f
pin=next(x for x in json.loads(pathlib.Path(a.pins).read_text()) if x['source_name']==src.name)
assert sha(src)==pin['source_sha'] and src.stat().st_size==pin['source_size']
pf=pq.ParquetFile(src);names=pf.schema_arrow.names;existing=names;n=pf.metadata.num_rows;assert n==pin['source_rows']
keytable=pf.read(columns=['ticker','trade_date','sec_cik'])
keys=list(zip(keytable['ticker'].to_pylist(),keytable['trade_date'].to_pylist()));assert len(set(keys))==n
keyid={k:i for i,k in enumerate(keys)};old_cik=keytable['sec_cik'].to_pylist()
identity=evidence('identity');assert sha(identity)=='72cff652c5a249f1a41050e55fb6164c6d257591408b4c5e467d12ef6cd6123f'
year=src.name.split('_')[1];lo=min(x[1] for x in keys);hi=max(x[1] for x in keys)
ix=pq.read_table(identity,filters=[('trade_date','>=',lo),('trade_date','<=',hi)],columns=['ticker','trade_date','recovered_sec_cik','identity_quality']).to_pylist()
im={(x['ticker'],x['trade_date']):x for x in ix};assert len(im)==len(ix)
newids=[im[k]['recovered_sec_cik'] if (old_cik[i] is None or old_cik[i]<=0) and k in im else None for i,k in enumerate(keys)]
joinids=[old_cik[i] if old_cik[i] is not None and old_cik[i]>0 else newids[i] for i in range(n)]
def verify_row(x,source_cik=None):
 i=x['rid'];assert keys[i]==(x['ticker'],x['trade_date']),(i,keys[i],x['ticker'],x['trade_date'])
 if source_cik is not None:assert joinids[i]==source_cik,(keys[i],joinids[i],source_cik)
 return i
def same(x,y):
 if x.equals(y):return True
 if pa.types.is_floating(x.type):return pc.all(pc.fill_null(pc.or_kleene(pc.or_kleene(pc.equal(x,y),pc.and_(pc.is_nan(x),pc.is_nan(y))),pc.and_(pc.is_null(x),pc.is_null(y))),False)).as_py() is True
 return False
B={
'total_assets':['total_assets','sec_assets','reported_total_assets','supplemental_assets','zalize_assets','syncster_quarter_assets','syncster_annual_assets','defeatbeta_balance_total_assets'],
'total_liabilities_net_minority_interest':['total_liabilities','sec_liabilities','reported_total_liabilities','supplemental_liabilities','zalize_liabilities','syncster_quarter_liabilities','syncster_annual_liabilities','defeatbeta_balance_total_liabilities_net_minority_interest'],
'current_assets':['sec_current_assets','reported_current_assets','additional_current_assets','syncster_quarter_current_assets','syncster_annual_current_assets','defeatbeta_balance_current_assets','cf_v11_current_assets'],
'current_liabilities':['sec_current_liabilities','reported_current_liabilities','additional_current_liabilities','syncster_quarter_current_liabilities','syncster_annual_current_liabilities','defeatbeta_balance_current_liabilities','cf_v11_current_liabilities'],
'cash_and_cash_equivalents':['defeatbeta_balance_cash_and_cash_equivalents','companyfacts_cash_usd','syncster_quarter_cash','syncster_annual_cash','zalize_cash'],
'stockholders_equity':['defeatbeta_balance_stockholders_equity','zalize_stockholders_equity','syncster_quarter_equity','syncster_annual_equity'],
'accounts_payable':['companyfacts_accounts_payable_current_usd','cf_v11_accounts_payable_current'],
'accounts_receivable':['cf_v11_receivables_current','syncster_quarter_receivables','syncster_annual_receivables'],
'long_term_debt':['sec_noncurrent_long_term_debt','companyfacts_debt_noncurrent_usd','syncster_quarter_long_term_debt','syncster_annual_long_term_debt'],
'current_debt':['sec_current_long_term_debt','cf_v11_debt_long_term_current','syncster_quarter_current_long_term_debt','syncster_annual_current_long_term_debt'],
'goodwill':['companyfacts_goodwill_usd']}
bs_sec={'total_assets':'assets','current_assets':'current_assets','total_liabilities_net_minority_interest':'liabilities','current_liabilities':'current_liabilities','long_term_debt':'debt_noncurrent','accounts_receivable':'receivables_current'}
for k,v in bs_sec.items():B.setdefault(k,[]).extend(f'sec_y{i}_fill_{v}' for i in range(1,7))
F={'total_revenue':'revenue','net_income_common_stockholders':'net_income','net_income':'net_income','basic_eps':'eps_basic','diluted_eps':'eps_diluted','gross_profit':'gross_profit','operating_income':'operating_income','operating_cash_flow':'operating_cash_flow','investing_cash_flow':'investing_cash_flow','financing_cash_flow':'financing_cash_flow'}
def equivalents(typ,item):
 if typ=='balance':return sorted(set(B.get(item,[]))&set(existing))
 a=[]
 if item in F:
  name=F[item]
  # net income common stockholders is not interchangeable with aggregate net income:
  # use only exact explicit field for that metric.
  if item!='net_income_common_stockholders':a.append(f'syncster_{typ}_{name}')
  if typ=='quarter' and item!='net_income_common_stockholders':
   if name in ('revenue','net_income','gross_profit','operating_income','eps_basic','eps_diluted','operating_cash_flow'):
    a.extend(f'sec_y{i}_fill_{name}_quarter' for i in range(1,7))
   a.extend([f'operating_cash_flow_quarter'] if item=='operating_cash_flow' else [])
  if typ=='quarter' and item in ('total_revenue','net_income_common_stockholders','basic_eps','diluted_eps'):a.append('defeatbeta_quarter_'+item)
 return sorted(set(a)&set(existing))

sync=evidence('syncster');zal=evidence('zalize')
assert sha(sync)=='22baf26a4211acef6500e34e64729718435d8bf5afff68786655d4ced410f08e' and sha(zal)=='47c3dc5ccb32def3b9dc3524cd60b252ded1c1e50263f514e29d86f40be4d65f'
c=duckdb.connect();c.execute("SET threads=1; SET memory_limit='1150MB'; SET preserve_insertion_order=true")
def batches(result):
 for batch in result.to_arrow_reader(4096):
  yield from batch.to_pylist()
quote=lambda x:'"'+x.replace('"','""')+'"'
all_sync=[x for x in pq.ParquetFile(sync).schema_arrow.names if x not in ('cik','accession','filed','period_end','duration_quarters')]
sync_sets={m:[f for f in all_sync if f'syncster_{m}_{f}' in names] for m in ('quarter','annual')}
zal_metrics=[x[0] for x in c.execute("SELECT DISTINCT metric FROM read_parquet(?) ORDER BY 1",[str(zal)]).fetchall() if not x[0].startswith('calc_') and 'zalize_'+x[0] in names]
alpha=evidence('alphadojo')
assert sha(alpha)=='8b88545d8da86de4fcd4478d5b350a0b914a1bae37f12a2007d63bf094763cbf'
alpha_schema=pq.ParquetFile(alpha).schema_arrow
alpha_numbers=[x.name for x in alpha_schema if pa.types.is_floating(x.type) and not x.name.startswith('calc_')]
alpha_meta=['release_id','report_period_end','public_on','report_period_name','org_type','accounting_standard','security_name','accounting_start_date','currency']
alpha_sets={m:[f for f in alpha_numbers if f'alphadojo_{m}_{f}' in names] for m in ('quarter','cumulative')}
vendor_cols=sorted({f'syncster_{m}_{f}' for m in sync_sets for f in sync_sets[m]+['filed','period_end','accession']}|{'zalize_'+x for x in zal_metrics+['period_end','public_on']}|{f'alphadojo_{m}_{f}' for m in alpha_sets for f in alpha_sets[m]+alpha_meta if f'alphadojo_{m}_{f}' in names})
assert set(vendor_cols)<=set(names)
# Source columns only. No changes to market cap, prices, existing non-null values or previous news/financial recovery.
# Explicit physical row IDs from Arrow, not a database output position. Every returned row is checked by key.
direct=evidence('direct');assert sha(direct)=='82d8075517662a51d92510d3ca747a18688d85eac816db98c89d224775f5caff'
c.execute("create temp view official as select * from read_parquet("+repr(str(direct))+")")
allmetrics=c.execute("select distinct typ,item_name from official order by 1,2").fetchall()
maps={f"recovery_{t}_{i}":equivalents(t,i) for t,i in allmetrics}
comp=sorted({f for a in maps.values() for f in a})
project=sorted(set(vendor_cols)|set(comp))
base=pf.read(columns=['ticker','trade_date']+project)
base=base.append_column('rid',pa.array(range(n),type=pa.int64())).append_column('join_cik',pa.array(joinids,type=pa.int64()))
c.register('base_arrow',base);c.execute("create temp table b as select * from base_arrow");c.unregister('base_arrow');del base;assert c.execute("select count(*),count(distinct(rid)),count(distinct(ticker,trade_date)) from b").fetchone()==(n,n,n)
vals={k:pf.read(columns=[k]).column(0).to_pylist() for k in vendor_cols};orig_nulls={k:sum(x is None for x in v) for k,v in vals.items()};counts=collections.Counter();metadata=collections.Counter();affected=set();prov={}
def fill(k,i,value,met=False):
 if value is None or vals[k][i] is not None:return False
 vals[k][i]=value;affected.add(i);(metadata if met else counts)[k]+=1;return True
def eq(a,b):
 if a is None or b is None:return False
 if isinstance(a,(int,float)) and isinstance(b,(int,float)):return abs(a-b)<=max(0.00001,abs(b)*1e-9)
 return a==b
# Prior exact validated releases, one per filing/date/period mode.
assert c.execute("SELECT count(*) FROM (SELECT cik,duration_quarters,filed FROM read_parquet(?) GROUP BY ALL HAVING count(*)>1)",[str(sync)]).fetchone()[0]==0
for mode,metrics in sync_sets.items():
 pref=f'syncster_{mode}_';dur=1 if mode=='quarter' else 4;h=180 if dur==1 else 460
 # If existing release metadata exists, use exactly that historical release; no later filing or period mixed.
 q=f"""SELECT b.rid,b.ticker,b.trade_date,s.* FROM b ASOF LEFT JOIN (SELECT * FROM read_parquet(?) WHERE duration_quarters={dur} AND filed>period_end) s ON b.join_cik=s.cik AND least(b.trade_date-INTERVAL '1 day',coalesce(b.{pref}filed,b.trade_date-INTERVAL '1 day'))>=s.filed WHERE s.filed IS NOT NULL AND date_diff('day',s.period_end,b.trade_date) BETWEEN 0 AND {h}
 AND (b.{pref}filed IS NULL OR b.{pref}filed=s.filed) AND (b.{pref}period_end IS NULL OR b.{pref}period_end=s.period_end) AND (b.{pref}accession IS NULL OR b.{pref}accession=s.accession)"""
 for r in batches(c.execute(q,[str(sync)])):
  i=verify_row(r,r['cik']);assert r['filed']<r['trade_date']
  oldmeta=any(vals[pref+x][i] is not None for x in ('filed','period_end','accession'))
  oldnum=[x for x in metrics if vals[pref+x][i] is not None]
  # Metadata-absent previously populated report must be corroborated by same source values before filling.
  if not oldmeta and oldnum and not any(eq(vals[pref+x][i],r[x]) for x in oldnum):continue
  changed=[x for x in metrics if fill(pref+x,i,r[x])]
  if not changed:continue
  mf=[x for x in ('filed','period_end','accession') if fill(pref+x,i,r[x],True)]
  prov.setdefault(i,{})['syncster_'+mode]=dict(filed=str(r['filed']),period_end=str(r['period_end']),accession=r['accession'],cik=r['cik'],fields=changed,metadata_filled=mf)
# Zalize source release exact dated value; max never substitutes for latest reported amount.
metrics=zal_metrics
c.execute("""CREATE TEMP TABLE zfacts AS SELECT cik,statement_end,public_on,metric,first(amount) amount FROM read_parquet(?) WHERE statement_end<=public_on GROUP BY 1,2,3,4 HAVING count(DISTINCT amount)=1""",[str(zal)])
wide=','.join(f"max(amount) FILTER(WHERE metric='{x}') AS {quote(x)}" for x in metrics)
c.execute(f"CREATE TEMP TABLE zevents AS SELECT cik,statement_end,public_on,{wide} FROM zfacts GROUP BY 1,2,3")
roll=','.join(f"last_value({quote(x)} IGNORE NULLS) OVER w AS {quote(x)},last_value(CASE WHEN {quote(x)} IS NOT NULL THEN public_on ELSE NULL END IGNORE NULLS) OVER w AS {quote(x+'_date')}" for x in metrics)
c.execute(f"""CREATE TEMP TABLE ztimeline AS WITH r AS(SELECT cik,statement_end,public_on,{roll} FROM zevents WINDOW w AS (PARTITION BY cik,statement_end ORDER BY public_on ROWS UNBOUNDED PRECEDING)),m AS(SELECT *,max(statement_end) OVER(PARTITION BY cik ORDER BY public_on RANGE UNBOUNDED PRECEDING) latest_period FROM r) SELECT * EXCLUDE(latest_period) FROM m WHERE statement_end=latest_period QUALIFY row_number() OVER(PARTITION BY cik,public_on ORDER BY statement_end DESC)=1""")
sql="""SELECT b.rid,b.ticker,b.trade_date,z.* FROM b ASOF LEFT JOIN ztimeline z ON b.join_cik=z.cik AND least(b.trade_date-INTERVAL '1 day',coalesce(b.zalize_public_on,b.trade_date-INTERVAL '1 day'))>=z.public_on WHERE z.public_on IS NOT NULL AND date_diff('day',z.statement_end,b.trade_date) BETWEEN 0 AND 180 AND (b.zalize_period_end IS NULL OR b.zalize_period_end=z.statement_end)"""
for r in batches(c.execute(sql)):
 i=verify_row(r,r['cik']);assert r['public_on']<r['trade_date'];oldmeta=vals['zalize_period_end'][i] is not None or vals['zalize_public_on'][i] is not None;oldnum=[x for x in metrics if vals['zalize_'+x][i] is not None]
 if not oldmeta and oldnum and not any(eq(vals['zalize_'+x][i],r[x]) for x in oldnum):continue
 changed={}
 for x in metrics:
  if r[x] is not None and vals['zalize_'+x][i] is None:
   assert r[x+'_date'] is not None and r[x+'_date']<r['trade_date']
   if fill('zalize_'+x,i,r[x]):changed[x]=str(r[x+'_date'])
 if not changed:continue
 mf=[]
 if fill('zalize_period_end',i,r['statement_end'],True):mf.append('period_end')
 if fill('zalize_public_on',i,r['public_on'],True):mf.append('public_on')
 prov.setdefault(i,{})['zalize']=dict(period_end=str(r['statement_end']),cik=r['cik'],metric_public_on=changed,metadata_filled=mf)
# AlphaDojo release archive has source publication dates beginning 2023-02, already validated
# ticker/exchange mappings from the earlier integration. Do not treat cumulative as a quarter or FY.
if c.execute("SELECT max(trade_date) FROM b").fetchone()[0]>=dt.date(2023,2,1):
 c.execute("""CREATE TEMP TABLE ad AS WITH x AS (SELECT *,max(report_period_end) OVER(PARTITION BY matched_ticker,report_type ORDER BY public_on RANGE UNBOUNDED PRECEDING) latest_period FROM read_parquet(?) WHERE public_on>report_period_end AND public_on IS NOT NULL AND report_period_end IS NOT NULL) SELECT * EXCLUDE(latest_period) FROM x WHERE report_period_end=latest_period QUALIFY row_number() OVER(PARTITION BY matched_ticker,report_type,public_on ORDER BY report_period_end DESC,release_id)=1""",[str(alpha)])
 for mode,metrics in alpha_sets.items():
  pre=f'alphadojo_{mode}_';report='quarter' if mode=='quarter' else 'accumulate'
  if not metrics or not all(pre+x in names for x in ('release_id','report_period_end','public_on','currency')):continue
  sql=f"""SELECT b.rid,b.ticker,b.trade_date,a.* FROM b ASOF LEFT JOIN (SELECT * FROM ad WHERE report_type=?) a ON b.ticker=a.matched_ticker AND least(b.trade_date-INTERVAL '1 day',coalesce(b.{pre}public_on,b.trade_date-INTERVAL '1 day'))>=a.public_on
  WHERE a.public_on IS NOT NULL AND date_diff('day',a.report_period_end,b.trade_date) BETWEEN 0 AND 180 AND (b.{pre}release_id IS NULL OR b.{pre}release_id=a.release_id) AND (b.{pre}report_period_end IS NULL OR b.{pre}report_period_end=a.report_period_end) AND (b.{pre}public_on IS NULL OR b.{pre}public_on=a.public_on) AND (b.{pre}currency IS NULL OR b.{pre}currency=a.currency)"""
  for r in batches(c.execute(sql,[report])):
   i=verify_row(r);assert r['matched_ticker']==keys[i][0] and r['public_on']<r['trade_date'];conf=set(r.get('conflicting_fields') or [])
   oldmeta=any(vals[pre+x][i] is not None for x in ('release_id','report_period_end','public_on'))
   oldnum=[x for x in metrics if vals[pre+x][i] is not None]
   if not oldmeta and oldnum and not any(eq(vals[pre+x][i],r[x]) for x in oldnum):continue
   # Keep exact vendor currency; no silent currency conversion. Exclude source conflict fields.
   if not r.get('currency'):continue
   changed=[x for x in metrics if x not in conf and fill(pre+x,i,r[x])]
   if not changed:continue
   mf=[x for x in alpha_meta if pre+x in vals and fill(pre+x,i,r.get(x),True)]
   prov.setdefault(i,{})['alphadojo_'+mode]=dict(public_on=str(r['public_on']),report_period_end=str(r['report_period_end']),release_id=r['release_id'],currency=r['currency'],fields=changed,metadata_filled=mf)

vendor_mod={k:pa.array(vals[k],type=pf.schema_arrow.field(k).type) for k in set(counts)|set(metadata)}
vendor_prov=pa.array([json.dumps(prov[i],sort_keys=True,separators=(',',':')) if i in prov else None for i in range(n)],type=pa.string())
vendor_stats={'vendor_numeric':sum(counts.values()),'vendor_metadata':sum(metadata.values()),'vendor_field_counts':dict(counts),'vendor_metadata_counts':dict(metadata),'vendor_days':len(affected),'syncster':sum(v for k,v in counts.items() if k.startswith('syncster_')),'zalize':sum(v for k,v in counts.items() if k.startswith('zalize_')),'alphadojo':sum(v for k,v in counts.items() if k.startswith('alphadojo_'))}
del prov,affected;gc.collect()
# Exact-match DefeatBeta releases plus the independently dated official statement timeline.
prior=evidence('matched');extra=evidence('extra')
assert sha(prior)=='83eb2797f9846c049845dd63bb5986c9b9f70499e64fd78194a7cf1610fa15d0' and sha(extra)=='e6a0c2b9fd51b85c5b1f35372339cddd3b10193ab236e97139dbe53ab73f9fba'
c.execute("""CREATE TEMP TABLE matched AS WITH shaped AS (SELECT *,CASE WHEN finance_type='balance_sheet' THEN 'balance' WHEN period_type='quarterly' THEN 'quarter' ELSE 'annual' END typ FROM read_parquet(?)),
 newest AS(SELECT *,max(period_end) OVER(PARTITION BY symbol,cik,typ,item_name,public_on) latest_day FROM shaped),
 valid AS(SELECT symbol,cik,typ,item_name,public_on,period_end,min(item_value) item_value,string_agg(distinct adsh,';') adsh,string_agg(distinct tag,';') tag FROM newest WHERE period_end=latest_day GROUP BY symbol,cik,typ,item_name,public_on,period_end HAVING count(DISTINCT item_value)=1),
 seq AS(SELECT *,max(period_end) OVER(PARTITION BY symbol,cik,typ,item_name ORDER BY public_on ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) latest_period FROM valid)
 SELECT * EXCLUDE(latest_period) FROM seq WHERE period_end=latest_period""",[[str(prior),str(extra)]])
newcols={};finprov={};exact_counts={};direct_counts={};precision_exclusions={};fintype=pa.decimal128(38,2);fdays=set()
def convert(x,k):
 with decimal.localcontext() as ctx:
  ctx.prec=80;v=x.quantize(decimal.Decimal('0.01'))
  if v!=x or len(v.as_tuple().digits)>38:
   precision_exclusions[k]=precision_exclusions.get(k,0)+1;return None
  return v
for typ,item in allmetrics:
 field=f'recovery_{typ}_{item}';old=maps[field];horizon=460 if typ=='annual' else 180
 missing=' AND '.join(f'b.{quote(k)} IS NULL' for k in old) or 'TRUE'
 arr=[None]*n
 sql=f"""SELECT b.rid,b.ticker,b.trade_date,t.cik,t.item_value,t.period_end,t.public_on,t.adsh,t.tag FROM b ASOF LEFT JOIN (SELECT * FROM matched WHERE typ=? AND item_name=?) t ON b.ticker=t.symbol AND b.join_cik=t.cik AND b.trade_date>t.public_on WHERE t.item_value IS NOT NULL AND date_diff('day',t.period_end,b.trade_date) BETWEEN 0 AND {horizon} AND {missing}"""
 exact=0
 for rr in batches(c.execute(sql,[typ,item])):
  j=verify_row(rr,rr['cik']);assert rr['public_on']<keys[j][1] and arr[j] is None;value=convert(rr['item_value'],field)
  if value is None:continue
  arr[j]=value;exact+=1;fdays.add(j);finprov.setdefault(j,{})[field]=[str(rr['period_end']),str(rr['public_on']),rr['adsh'],rr['tag']]
 directn=0
 sql=f"""SELECT b.rid,b.ticker,b.trade_date,t.cik,t.item_value,t.period_end,t.public_on,t.adsh,t.tag FROM b ASOF LEFT JOIN (SELECT * FROM official WHERE typ=? AND item_name=?) t ON b.join_cik=t.cik AND b.trade_date>t.public_on WHERE t.item_value IS NOT NULL AND date_diff('day',t.period_end,b.trade_date) BETWEEN 0 AND {horizon} AND {missing}"""
 for rr in batches(c.execute(sql,[typ,item])):
  j=verify_row(rr,rr['cik']);assert rr['public_on']<keys[j][1]
  if arr[j] is not None or any(vals[k][j] is not None for k in old if k in vals):continue
  value=convert(rr['item_value'],field)
  if value is None:continue
  arr[j]=value;directn+=1;fdays.add(j);finprov.setdefault(j,{})[field]=[str(rr['period_end']),str(rr['public_on']),rr['adsh'],rr['tag']]
 newcols[field]=pa.array(arr,type=fintype);exact_counts[field]=exact;direct_counts[field]=directn
newcols['recovery_financial_provenance']=pa.array([json.dumps(finprov[j],sort_keys=True,separators=(',',':')) if j in finprov else None for j in range(n)],type=pa.string())
del vals,finprov;gc.collect();c.close()
fda=evidence('fda');fr=pq.read_table(fda).to_pylist();fa={};fda_count=0
for rr in fr:
 k=(rr['ticker'],rr['trade_date']);j=keyid.get(k)
 if j is None:continue
 assert rr['sec_cik']==joinids[j] and rr['publication_date']<k[1];fa.setdefault(j,[]).append({k:str(v) if isinstance(v,(dt.date,dt.datetime)) else v for k,v in rr.items() if k not in ('ticker','trade_date','sec_cik')});fda_count+=1
newcols['recovery_fda_events_json']=pa.array([json.dumps(fa[j],sort_keys=True,separators=(',',':')) if j in fa else None for j in range(n)],type=pa.string())
newcols['recovery_sec_cik']=pa.array(newids,type=pa.int64())
newcols['recovery_sec_identity_quality']=pa.array(['exact prior historical ISIN and issuer name mapping' if v is not None else None for v in newids],type=pa.string())
news=evidence('news_'+year);news_rows=pq.read_table(news,filters=[('trade_date','>=',lo),('trade_date','<=',hi)]).to_pylist();events=[None]*n;news_count=news_stock_dates=0
for rr in news_rows:
 k=(rr['ticker'],rr['trade_date']);j=keyid.get(k)
 if j is None:continue
 assert events[j] is None;ar=json.loads(rr['events_json']);assert ar and all(dt.date.fromisoformat(v['available_on'])<k[1] for v in ar)
 events[j]=rr['events_json'];news_count+=len(ar);news_stock_dates+=1
newcols['recovery_news_events_json']=pa.array(events,type=pa.string())
newcols['recovery_vendor_financial_provenance']=vendor_prov
ins_receipt=json.loads(evidence('insider_receipt').read_text())
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
daily=evidence('insider_daily');accessions=evidence('insider_accessions');assert sha(daily)==ins_receipt['daily_sha'] and sha(accessions)==ins_receipt['assignments_sha']
manifest={r['file']:r for r in json.loads(evidence('insider_manifest').read_text())}; expected=manifest.get(pin['draft_name'],{'rows':0,'filings':0})
dt=pq.read_table(daily);fields=[f for f in dt.schema if f.name not in ('ticker','trade_date')];lookup={(r['ticker'],r['trade_date']):r for r in dt.to_pylist()};assert len(lookup)==dt.num_rows
ev={}
for r in pq.read_table(accessions).to_pylist():
 assert r['public_date']<r['trade_date'];ev.setdefault((r['ticker'],r['trade_date']),[]).append({'accession':r['accession_number'],'public_on':r['public_date'].isoformat(),'cik':r['cik'],'document_type':r['document_type']})
assert set(ev)==set(lookup)
fields=[pa.field(f.name,f.type,nullable=True) for f in fields]+[pa.field('recovery_sec_insider_accessions_json',pa.string())]
br=json.loads(evidence('bdc_receipt').read_text());bf=evidence('bdc_daily');assert sha(bf)==br['daily_sha']
bm={r['file']:r for r in json.loads(evidence('bdc_manifest').read_text())};be=bm.get(pin['draft_name'],{'values':0,'dates':0})
bdc={};bp={}
for r in pq.read_table(bf).to_pylist():
 k=(r['ticker'],r['trade_date']);assert r['public_on']<r['trade_date']; f='recovery_'+r['field'];v=bdc.setdefault(k,{});assert f not in v;v[f]=r['value'];bp.setdefault(k,{})[f]={'period_end':r['period_end'].isoformat(),'public_on':r['public_on'].isoformat(),'accessions':r['accessions'],'tag':r['tag'],'unit':r['unit'],'quarters':r['quarters']}
assert sum(len(v) for v in bdc.values())==br['daily_numeric_values'] and len(bdc)==br['daily_stock_dates']
bdcfields=[pa.field('recovery_'+x,pa.float64()) for x in sorted(br['field_counts'])]+[pa.field('recovery_bdc_provenance_json',pa.string())]

hits=filings=bdchits=bdcvalues=0
matches=[lookup.get(k) for k in keys]
for j,(k,m) in enumerate(zip(keys,matches)):
 if m is None:continue
 assert all(rr['cik']==joinids[j] for rr in ev[k]);hits+=1;filings+=m['recovery_sec_insider_filings']
for f in fields[:-1]:newcols[f.name]=pa.array([m.get(f.name) if m is not None else None for m in matches],type=f.type)
newcols['recovery_sec_insider_accessions_json']=pa.array([json.dumps(ev[k],sort_keys=True,separators=(',',':')) if k in ev else None for k in keys],type=pa.string())
matches=[bdc.get(k) for k in keys];bdchits=sum(m is not None for m in matches);bdcvalues=sum(len(m) for m in matches if m is not None)
for f in bdcfields[:-1]:newcols[f.name]=pa.array([m.get(f.name) if m is not None else None for m in matches],type=f.type)
newcols['recovery_bdc_provenance_json']=pa.array([json.dumps(bp[k],sort_keys=True,separators=(',',':')) if k in bp else None for k in keys],type=pa.string())
assert hits==expected['rows'] and filings==expected['filings'] and bdchits==be['dates'] and bdcvalues==be['values'],(src.name,hits,filings,expected,bdchits,bdcvalues,be)
assert not set(newcols)&set(names)
schema=pa.schema(list(pf.schema_arrow)+[pa.field(k,v.type) for k,v in newcols.items()],metadata=pf.schema_arrow.metadata)
output=dest/pin['draft_name'];tmp=output.with_suffix('.tmp');assert not output.exists();off=0
with pq.ParquetWriter(tmp,schema,compression='zstd',use_dictionary=True) as w:
 for batch in pf.iter_batches(batch_size=4096):
  batchkeys=list(zip(batch['ticker'].to_pylist(),batch['trade_date'].to_pylist()));assert batchkeys==keys[off:off+len(batch)]
  cols=[vendor_mod[k].slice(off,len(batch)) if k in vendor_mod else batch[k] for k in names]
  cols.extend(v.slice(off,len(batch)) for v in newcols.values());w.write_batch(pa.RecordBatch.from_arrays(cols,schema=schema));off+=len(batch)
assert off==n
q=pq.ParquetFile(tmp);assert q.metadata.num_rows==n and q.schema_arrow==schema;seen=0
for b,d in zip(pf.iter_batches(batch_size=4096),q.iter_batches(batch_size=4096)):
 assert len(b)==len(d)
 for j,k in enumerate(names):
  x,y=b.column(j),d.column(j)
  if k not in vendor_mod:assert same(x,y),(k,seen)
  else:mask=pc.is_valid(x);assert same(x.filter(mask),y.filter(mask)),(k,seen)
 assert list(zip(d['ticker'].to_pylist(),d['trade_date'].to_pylist()))==keys[seen:seen+len(d)]
 seen+=len(b)
assert seen==n and sha(src)==pin['source_sha']
for k,v in {**vendor_mod,**newcols}.items():assert same(q.read(columns=[k]).column(0).combine_chunks(),v),k
# Independently verify actual written key-to-identity/news alignment by joining output file to original evidence.
c=duckdb.connect();c.execute("SET threads=1; SET memory_limit='750MB'; SET preserve_insertion_order=true")
ic=c.execute("""SELECT count(*) FILTER (WHERE a.recovery_sec_cik IS DISTINCT FROM CASE WHEN a.sec_cik IS NULL OR a.sec_cik<=0 THEN i.recovered_sec_cik ELSE NULL END) FROM read_parquet(?) a LEFT JOIN read_parquet(?) i USING(ticker,trade_date)""",[str(tmp),str(identity)]).fetchone()[0]
nc=c.execute("""SELECT count(*) FILTER (WHERE a.recovery_news_events_json IS DISTINCT FROM j.events_json) FROM read_parquet(?) a LEFT JOIN read_parquet(?) j USING(ticker,trade_date)""",[str(tmp),str(news)]).fetchone()[0]
assert ic==0 and nc==0,(ic,nc)
tmp.replace(output)
r=dict(file=output.name,source_name=src.name,original_source_sha=pin['source_sha'],draft_id=pin['draft_id'],draft_prior_sha=pin['draft_prior_sha'],output_sha=sha(output),output_bytes=output.stat().st_size,rows=n,original_fields=len(names),output_fields=len(schema),original_nonnull_preserved=True,unchanged_original_fields_equal=True,actual_identity_key_mismatches=ic,actual_news_key_mismatches=nc,matched_sec_numeric=sum(exact_counts.values()),direct_sec_numeric=sum(direct_counts.values()),financial_days=len(fdays),matched_sec_field_counts=exact_counts,direct_sec_field_counts=direct_counts,precision_exclusions=precision_exclusions,recovered_cik=sum(v is not None for v in newids),news_events=news_count,news_stock_dates=news_stock_dates,fda_events=fda_count,insider_filings=filings,insider_dates=hits,bdc_values=bdcvalues,bdc_dates=bdchits,all_source_rows_explicitly_key_checked=True,**vendor_stats)
(dest/(output.stem+'_corrected_receipt.json')).write_text(json.dumps(r,indent=2));print(json.dumps({k:v for k,v in r.items() if not isinstance(v,dict)},indent=2),flush=True)
