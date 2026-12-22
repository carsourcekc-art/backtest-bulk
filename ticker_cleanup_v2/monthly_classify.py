"""Historical eligibility classification. No data field modifications. All removals reversible."""
import argparse,collections,csv,datetime as dt,gzip,hashlib,json,pathlib,re,sys
import pyarrow.parquet as pq
from eligibility_types import types,alias,norm,PROTECT
p=argparse.ArgumentParser();p.add_argument('--month',required=True);p.add_argument('--history',required=True);p.add_argument('--av-dir',required=True);p.add_argument('--full',nargs='+',required=True);p.add_argument('--out',required=True);a=p.parse_args();H=pathlib.Path(a.history);out=pathlib.Path(a.out);out.mkdir(parents=True,exist_ok=True)
def gz(p):
 with gzip.open(p,'rt',encoding='utf8') as f:return json.load(f)
def digest(p):
 with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
master={};daily=collections.defaultdict(list)
cols=['ticker','trade_date','company','exchange','isin','sec_cik','sec_registrant_name','quote_type']
for src in a.full:
 f=pq.ParquetFile(src);use=[c for c in cols if c in f.schema_arrow.names];assert 'ticker' in use and 'trade_date' in use
 for b in f.iter_batches(columns=use,batch_size=32768):
  for r in b.to_pylist():
   d=str(r['trade_date'])[:10];t=norm(r['ticker']);assert d[:7]==a.month and t
   key=t,d;assert key not in master,('duplicate original key',key);master[key]=r;daily[d].append(t)
assert master
# Read validated day evidence; any failed essential source pauses this month, not silent default.
news={};listed_near={};actual_days=sorted(daily)
for d in actual_days:
 q=H/'days'/f'{d}.json.gz';assert q.is_file(),f'waiting for dated evidence {d}';z=gz(q);assert not z['errors'],(d,z['errors']);assert z.get('OTC') and z.get('NMS');news[d]=z
# Name evidence uses first/last available trading sessions of a month; exact, stable security descriptions.
refs=[]
for q in sorted((H/'names').glob(a.month+'*.json.gz')):
 z=gz(q)
 if z.get('errors'):continue
 if not z.get('names'):continue
 nm=collections.defaultdict(list)
 for ticker,name,country,ex in z['names']:
  for t in alias(ticker):nm[t].append((name,country,ex))
 refs.append((z['date'],z.get('commit'),nm))
avs=[]
for q in sorted(pathlib.Path(a.av_dir).glob('av_*.csv')):
 d=q.stem[3:]
 if abs((dt.date.fromisoformat(d)-dt.date.fromisoformat(actual_days[len(actual_days)//2])).days)>40:continue
 m={norm(r['symbol']):r for r in csv.DictReader(open(q))};assert len(m)>1000;avs.append((d,digest(q),m))
if actual_days[-1]<'2021-01-30':assert avs,'missing dated AV snapshots'
else:assert refs,'missing date-range named listing snapshots'
# Protect nearby actual US listings even if a single day's reporting or directory is missing.
for d in actual_days:
 near=set()
 for d2,z in news.items():
  if abs((dt.date.fromisoformat(d)-dt.date.fromisoformat(d2)).days)<=7:near.update(z.get('listed',[]));near.update(z.get('NMS',[]))
 for _,_,m in avs:near.update(m)
 # Also use available neighboring month named snapshots as credible signal only, never exclusion by absence.
 listed_near[d]=near
header=['ticker','trade_date','security_id','decision','reason','evidence_source','evidence_asof','evidence_id'];cts=collections.Counter();dailycts=collections.defaultdict(collections.Counter)
with (out/'decisions.csv').open('w',newline='') as f,(out/'keys.csv').open('w',newline='') as kf:
 w=csv.DictWriter(f,fieldnames=header);w.writeheader();kw=csv.writer(kf);kw.writerow(['ticker','trade_date','security_id','decision'])
 for d in actual_days:
  z=news[d];nms=set(z['NMS']);otc=set(z['OTC']);listed=set(z.get('listed',[]));
  for t in daily[d]:
   r=master[t,d];ex=norm(r.get('exchange'));company=norm(r.get('company'));sid=norm(r.get('isin'));eligible=t in listed or t in nms;near=t in listed_near[d];decision='keep';reason='eligible_dated_or_credible';source='dated_sources';eid=z.get('commit') or z['NMS_sha'];asof=d
   evidence=[]
   for date,ref,m in refs:
    for name,country,exchange in m.get(t,[]):evidence.append((date,ref,name,types(name)))
   for date,ref,m in avs:
    if t in m:
     v=m[t];k='fund_etf' if v.get('assetType')=='ETF' else types(v.get('name'));evidence.append((date,ref,v.get('name'),k))
   kset={x[3] for x in evidence};known={x for x in kset if x is not None};exact=[x for x in evidence if x[0]==d]
   # Never remove based on a symbol suffix or one ambiguous name snapshot. Stable two snapshots or exact-date proof.
   stable=len({x[0] for x in evidence})>=2 and len(kset)==1 and bool(known)
   direct=bool(exact) and len({x[3] for x in exact})==1 and exact[0][3] is not None
   if t in PROTECT:reason='protected_reference'
   elif (stable or direct) and (eligible or near or exact):
    reason=exact[0][3] if direct else next(iter(known));decision='exclude_confirmed';source='dated_listing_security_description';eid=';'.join(str(x[1]) for x in evidence[:4]);asof=exact[0][0] if direct else evidence[0][0]
   elif t in otc and not eligible and not near:
    decision='exclude_confirmed';reason='otc_only_dated_ORF';source='FINRA_ORF_and_NMS_plus_national_dated_membership';eid=z['OTC_sha']+';'+z['NMS_sha'];asof=d
   elif eligible or near or evidence:reason='positive_or_credible_US_listing'
   elif re.search(r'NASDAQ|NYSE|AMEX|CBOE|TXSE|IEX',ex):reason='unresolved_conflicting_exchange_claim_retained'
   elif 'OTC' in ex:decision='separate_residual';reason='retrospective_OTC_label_no_positive_dated_eligibility';source='ORF_NMS_dated_listing_nearby_checks';eid=z['OTC_sha']+';'+z['NMS_sha']
   elif company or r.get('isin') or r.get('sec_cik'):reason='unresolved_identity_retained'
   else:decision='separate_residual';reason='unidentified_no_credible_eligible_signal_after_bulk_checks';source='ORF_NMS_dated_listing_nearby_checks';eid=z['OTC_sha']+';'+z['NMS_sha']
   cts[decision,reason]+=1;dailycts[d][decision]+=1;kw.writerow([t,d,sid,decision]);
   if decision!='keep':w.writerow(dict(ticker=t,trade_date=d,security_id='',decision=decision,reason=reason,evidence_source=source,evidence_asof=asof,evidence_id=eid))
report={'month':a.month,'rows':len(master),'counts':[{'decision':k[0],'reason':k[1],'rows':n} for k,n in cts.items()],'daily':{d:dict(v) for d,v in dailycts.items()},'source_files':[{'name':pathlib.Path(s).name,'sha256':digest(s)} for s in a.full],'key_sha':digest(out/'keys.csv'),'decision_sha':digest(out/'decisions.csv')};(out/'classification_report.json').write_text(json.dumps(report,indent=2));print(json.dumps({'month':a.month,'rows':len(master),'counts':dict(collections.Counter({d:sum(v for (decision,_),v in cts.items() if d==decision) for d in ['keep','exclude_confirmed','separate_residual']}))}))
