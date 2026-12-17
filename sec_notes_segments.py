"""Read from public SEC Notes only; emit dated as-filed US GAAP segment facts."""
import argparse,csv,datetime as dt,hashlib,io,json,math,re,tempfile,zipfile
from decimal import Decimal,InvalidOperation,getcontext
getcontext().prec=44
from pathlib import Path
from urllib.parse import urlparse
import pyarrow as pa,pyarrow.parquet as pq
from bulk import get,Links,SEC
INDEX=SEC+'financial-statement-notes-data-sets'
START,END=dt.date(2020,5,20),dt.date(2026,5,19)
TAGS=set('RevenueFromContractWithCustomerExcludingAssessedTax RevenueFromContractWithCustomerIncludingAssessedTax Revenues SalesRevenueNet SalesRevenueGoodsNet SalesRevenueServicesNet OperatingIncomeLoss ProfitLoss SegmentProfitLoss GrossProfit CostOfRevenue CostOfGoodsAndServicesSold OperatingExpenses ResearchAndDevelopmentExpense InterestExpense Assets SegmentAssets PaymentsToAcquirePropertyPlantAndEquipment DepreciationDepletionAndAmortization DepreciationDepletionAndAmortizationPropertyPlantAndEquipment'.split())
TOKENS={x.encode() for x in TAGS}
AXES={'BusinessSegments':'business_segment_id','Geographical':'geography_segment_id','ProductOrService':'product_segment_id'}
HASH=re.compile(r'^(?:0x)?[0-9a-fA-F]{32}$')
FORMS={'10-K','10-K/A','10-Q','10-Q/A','20-F','20-F/A','40-F','40-F/A'}
A=re.compile(r'^(20[0-9]{2})(?:q([1-4])|_(0[1-9]|1[0-2]))_notes\.zip$',re.I)
DU=dt.timedelta(days=1)
csv.field_size_limit(4_194_304)
COLS=pa.schema([('cik',pa.int64()),('accession',pa.string()),('form',pa.string()),('filing_date',pa.date32()),('accepted_eastern_local',pa.timestamp('ms')),('visible_on',pa.date32()),('fiscal_report_period',pa.date32()),('fact_period_end',pa.date32()),('quarters',pa.int16()),('duration_offset_fraction',pa.float64()),('period_end_offset_fraction',pa.float64()),('concept',pa.string()),('taxonomy_version',pa.string()),('currency',pa.string()),('sec_dimensional_hash',pa.string()),('business_segment_id',pa.string()),('geography_segment_id',pa.string()),('product_segment_id',pa.string()),('fact_priority',pa.int16()),('source_decimals',pa.int16()),('reported_value',pa.decimal128(36,4))])

def plan(year):
    p=Links();p.feed(get(INDEX).decode())
    need={(year,m) for m in range(1,13) if dt.date(year,m,1)<=END and (year!=2020 or m>=5)}
    files={}
    for url in p.urls:
       n=Path(urlparse(url).path).name; m=A.fullmatch(n)
       if not m or urlparse(url).hostname!='www.sec.gov':continue
       yy,q,mo=m.groups();yy=int(yy)
       ms={int(mo)} if mo else set(range(3*int(q)-2,3*int(q)+1))
       if not {(yy,x) for x in ms}&need:continue
       for month in ms:
         if (yy,month) not in need:continue
         if month in files:raise ValueError(f'Ambiguous covering archive {yy}-{month}')
         files[month]=url
    if set((year,x) for x in files)!=need:raise ValueError('SEC archive index does not cover requested date range')
    return list(dict.fromkeys(files[k] for k in sorted(files)))

def value(x,scale=4,integral=32):
    if not x:return None
    d=Decimal(x)
    if not d.is_finite() or abs(d)>=10**integral or d!=d.quantize(Decimal(10)**-scale):raise ValueError()
    return d

def offset_value(x):
    if not x:return None
    v=float(x)
    if not math.isfinite(v):raise ValueError('bad_offsets')
    return v

def day(x):return dt.datetime.strptime(x[:8],'%Y%m%d').date()
def member(z,name):
    matches=[x for x in z.namelist() if Path(x).name.lower()==name+'.tsv']
    if len(matches)!=1:raise ValueError(f'Missing or duplicate {name}')
    return z.open(matches[0])
def row(x,encoding='utf-8'):return next(csv.reader((x.decode(encoding),),delimiter='\t',strict=True))
def tables(z,name):
    with member(z,name) as f:
      fields=row(next(f),'utf-8-sig')
      for raw in f:
         v=row(raw)
         if len(fields)!=len(v):raise ValueError(f'{name}: malformed SEC record')
         yield dict(zip(fields,v))

def extract(z,lo,hi,emit):
    seen=set(); subs={}; dims={}; invalid_reasons={}
    counts=dict(submissions=0,dimensions=0,numeric_records=0,other_tags=0,filing_outside_selection=0,missing_or_nonselected_dimension=0,excluded_coregistrar=0,invalid_selected=0,exact_duplicates=0,emitted=0)
    for r in tables(z,'sub'):
      counts['submissions']+=1
      if r['form'] not in FORMS or not re.fullmatch(r'[0-9]{10}-[0-9]{2}-[0-9]{6}',r['adsh']):continue
      try:
        filed=day(r['filed']);accepted=dt.datetime.fromisoformat(r['accepted']);period=day(r['period']);cik=int(r['cik'])
        if accepted.tzinfo is not None or cik<=0 or period>filed or not lo<=filed<=hi:continue
        vis=max(filed,accepted.date())
        if vis>hi:continue
      except (ValueError,TypeError):continue
      v=(cik,r['adsh'],r['form'],filed,accepted.replace(microsecond=0),vis,period)
      if r['adsh'] in subs and subs[r['adsh']]!=v:raise ValueError('Conflicting SEC submission accession')
      subs[r['adsh']]=v
    for r in tables(z,'dim'):
      counts['dimensions']+=1
      fingerprint=(r.get('dimhash') or r.get('dimh') or '').lower().removeprefix('0x')
      if not HASH.fullmatch(fingerprint) or r['segt']!='0':continue
      keys={}
      for seg in r['segments'].split(';'):
        axis,sep,label=seg.partition('=')
        if axis in AXES and sep and label and axis not in keys:keys[axis]=label
      if not keys:continue
      if fingerprint in dims and dims[fingerprint]!=keys:raise ValueError('Conflicting SEC dimension hash')
      dims[fingerprint]=keys
    with member(z,'num') as f:
      fields=row(next(f),'utf-8-sig')
      if fields[:2]!=['adsh','tag']:raise ValueError('Unexpected SEC NUM field order')
      for raw in f:
        counts['numeric_records']+=1
        short=raw.split(b'\t',2)
        if len(short)<2 or short[1] not in TOKENS:counts['other_tags']+=1;continue
        try:
          fields2=row(raw)
          if len(fields)!=len(fields2):raise ValueError('row_width')
          r=dict(zip(fields,fields2))
          if r['adsh'] not in subs:counts['filing_outside_selection']+=1;continue
          sub=subs[r['adsh']]
          ident=r['dimh'].lower().removeprefix('0x')
          if ident not in dims:counts['missing_or_nonselected_dimension']+=1;continue
          if r.get('coreg','').strip():counts['excluded_coregistrar']+=1;continue
          if not re.fullmatch(r'us-gaap/20[0-9]{2}',r['version']):raise ValueError('non_gaap_taxonomy')
          if not re.fullmatch('[A-Z]{3}',r['uom']):raise ValueError('noncurrency_unit')
          factday=day(r['ddate']);n=int(r['qtrs']);ip=int(r['iprx']);price=value(r['value'])
          if factday>sub[5]:raise ValueError('fact_period_after_availability')
          if not 0<=n<=40 or not 0<=ip<=99:raise ValueError('duration_or_priority_outside_scope')
          if price is None:raise ValueError('missing_reported_value')
          dp=int(r['dcml']) if r.get('dcml') else None
          duration=offset_value(r.get('durp'));offset=offset_value(r.get('datp'))
        except (csv.Error,UnicodeError,ValueError,InvalidOperation,KeyError,StopIteration) as e:
          allow={'bad_offsets','row_width','non_gaap_taxonomy','noncurrency_unit','fact_period_after_availability','duration_or_priority_outside_scope','missing_reported_value'}
          reason=str(e) if str(e) in allow else type(e).__name__
          invalid_reasons[reason]=invalid_reasons.get(reason,0)+1
          counts['invalid_selected']+=1;continue
        # Custom dimension names are public filing identifiers but could embed personal names:
        # retain stable issuer+axis hashes and the complete SEC dimensional hash, never raw labels.
        mapping=tuple(hashlib.sha256(f'{sub[0]}|{a}|{dims[ident][a]}'.encode()).hexdigest() if a in dims[ident] else None for a in AXES)
        v=(*sub,factday,n,duration,offset,r['tag'],r['version'],r['uom'],ident,*mapping,ip,dp,price)
        if v in seen:counts['exact_duplicates']+=1;continue
        seen.add(v);emit(v);counts['emitted']+=1
    assert counts['numeric_records']==sum(v for k,v in counts.items() if k not in ('submissions','dimensions','numeric_records'))
    counts['invalid_reasons']=invalid_reasons
    return counts

def run(year,out,archives=None):
    lo,hi=max(START,dt.date(year,1,1)),min(END,dt.date(year,12,31))
    urls=archives or plan(year); out.mkdir(exist_ok=False,parents=True)
    receipts=[]
    with tempfile.TemporaryDirectory() as tmp:
      for supplied in urls:
        basename=Path(urlparse(str(supplied)).path).name
        if not A.fullmatch(basename):raise ValueError('Unexpected official archive basename')
        if archives:
          src=supplied
          with src.open('rb') as f:sha=hashlib.file_digest(f,'sha256').hexdigest()
        else:
          src=Path(tmp)/basename;sha=get(supplied,src)
        rows=[];outputs=[]; name=basename.removesuffix('.zip')
        def flush():
          if not rows:return
          p=out/f'SEC_Notes_Segments_{name}_{len(outputs)+1:02d}.parquet'
          table=pa.Table.from_arrays(list(map(list,zip(*rows))),schema=COLS)
          pq.write_table(table,p,compression='zstd',row_group_size=16384)
          pf=pq.ParquetFile(p)
          if pf.metadata.num_rows!=len(rows) or pf.schema_arrow!=COLS or p.stat().st_size>10*1024**2:raise ValueError('Output bound or schema violation')
          with p.open('rb') as f: digest=hashlib.file_digest(f,'sha256').hexdigest()
          outputs.append(dict(file=p.name,rows=len(rows),bytes=p.stat().st_size,sha256=digest));rows.clear()
        def emit(v):
          rows.append(v)
          if len(rows)>=30000:flush()
        with zipfile.ZipFile(src) as z: counts=extract(z,lo,hi,emit)
        flush()
        assert counts['emitted']==sum(x['rows'] for x in outputs)
        print(basename,counts['emitted'],flush=True)
        receipts.append(dict(archive=basename,official_url=None if archives else supplied,archive_sha256=sha,counts=counts,outputs=outputs))
        if not archives:src.unlink()
    n=sum(r['counts']['emitted'] for r in receipts)
    if not n:raise ValueError('No eligible dimensional facts')
    (out/'manifest.json').write_text(json.dumps(dict(status='TEST_ONLY' if archives else 'PASS',source=INDEX,year=year,rows=n,archives=receipts,concepts=sorted(TAGS),
      availability='Only at trading sessions strictly after max(original SEC filed day, EDGAR accepted Eastern date). No consolidated dimensionless figures or raw labels. Repeated facts/amendments remain as-filed. Never sum across dimension contexts. Fact period is SEC month-rounded; retain SEC source fractions for duration and month-end offsets.'),indent=2))
if __name__=='__main__':
  p=argparse.ArgumentParser(description=__doc__);p.add_argument('year',type=int,choices=range(2020,2027));p.add_argument('--out',type=Path,required=True);p.add_argument('--archives',nargs='+',type=Path)
  a=p.parse_args();run(a.year,a.out,a.archives)
