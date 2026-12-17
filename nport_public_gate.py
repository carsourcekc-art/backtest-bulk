"""Fail-closed exporter for SEC-only N-PORT aggregate Parquet artifacts.

The workflow must supply only official SEC inputs and send outputs from a new
directory. Never mount Drive, master data, secrets, raw source archive, or a
private universe in the public-summary job. The gate does not prove lineage
from file contents; isolate the job and pin source-only worker code as well.
"""
import argparse,datetime as dt,hashlib,json,re
from pathlib import Path
import duckdb
q=lambda s:"'"+str(s).replace("'","''")+"'"
def goodcusip(x):
    chars="0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ*@#"
    return len(x)==9 and x[-1] in chars[:10] and all(t in chars for t in x) and sum(sum(divmod(chars.index(t)*(1+i%2),10)) for i,t in enumerate(x))%10==0

COLS={
'report_date':'DATE','visible_date':'DATE','cusip':'VARCHAR',
'reported_fund_series':'INTEGER','reported_shares':'DECIMAL(34,6)',
'reported_value_usd_partial':'DECIMAL(34,4)','reported_usd_lots':'INTEGER',
'reported_lots':'INTEGER','reported_funds_with_nav_weight':'INTEGER',
'mean_reported_fund_weight_pct':'DECIMAL(20,8)','prior_carry_in':'BOOLEAN'}
PAT=re.compile(r'NPORT_Reported_Fund_Equity_Year(202[0-6])_part([0-9]{2,3})\.parquet\Z')
END=dt.date(2026,5,19); START=dt.date(2020,5,20)

def export(src,out,year):
    files=sorted(src.iterdir()); matched=[]
    for p in files:
        if p.name=='NPORT_Holdings_Receipt.json' and p.is_file() and not p.is_symlink():continue
        m=PAT.fullmatch(p.name)
        if not (m and int(m[1])==year and p.is_file() and not p.is_symlink() and 0<p.stat().st_size<=25*1024**2):
            raise ValueError(f'Unexpected source directory entry: {p.name}')
        matched.append(p)
    if not matched or out.exists():raise ValueError('Expected nonempty inputs and nonexistent output directory')
    receipt=src/'NPORT_Holdings_Receipt.json'
    if not receipt.is_file() or receipt.is_symlink() or receipt.stat().st_size>200_000:
        raise ValueError('Missing bounded worker receipt')
    raw=json.loads(receipt.read_text(encoding='utf-8'))
    expected='https://www.sec.gov/data-research/sec-markets-data/form-n-port-data-sets'
    if raw['status']!='PASS' or raw['year']!=year or raw['source']!=expected:
        raise ValueError('Unexpected production lineage')
    archives=[]; periods=set()
    for detail in raw['input']:
        m=re.fullmatch(r'https://www\.sec\.gov/files/dera/data/form-n-port-data-sets/(20[0-9]{2})q([1-4])_nport\.zip',detail['origin'])
        if not m or not re.fullmatch(r'[0-9a-f]{64}',detail['sha256']):raise ValueError('Unexpected archive origin')
        period=tuple(map(int,m.groups()))
        if period in periods:raise ValueError('Duplicate archive provenance')
        periods.add(period)
        if any(type(detail[k]) is not int or detail[k]<0 for k in ('filing','positions')):
           raise ValueError('Unexpected archive counts')
        archives.append({k:detail[k] for k in ('origin','sha256','filing','positions')})
    expected_periods={(y,k) for y in (year-1,year) for k in range(1,5)
        if (y<year or dt.date(y,3*k-2,1)<=END) and (y>2019 or k==4)}
    if periods!=expected_periods:raise ValueError('Incomplete worker archive provenance')
    entries={f['file']:f for f in raw['files']}
    if len(entries)!=len(raw['files']) or set(entries)!={p.name for p in matched}:raise ValueError('Worker file list conflict')
    for p in matched:
        with p.open('rb') as f:digest=hashlib.file_digest(f,'sha256').hexdigest()
        if digest!=entries[p.name]['sha256'] or p.stat().st_size!=entries[p.name]['bytes']:raise ValueError('Worker file checksum mismatch')
    out.mkdir(parents=True)
    with duckdb.connect(config={'threads':2,'memory_limit':'1400MB'}) as c:
        for p in matched:
            rs=c.execute(f'DESCRIBE SELECT * FROM read_parquet({q(p)})').fetchall()
            if [(r[0],r[1]) for r in rs]!=list(COLS.items()):raise ValueError('Unapproved column or type')
        rel='read_parquet(['+','.join(q(f) for f in matched)+'])'
        lo=max(START,dt.date(year,1,1)); hi=min(END,dt.date(year,12,31))
        min_report=lo-dt.timedelta(days=200) if year>2020 else dt.date(2019,1,1)
        # Exact key uniqueness across pieces; direct raw identifiers are never included.
        total,unique,bad=c.execute(f"""SELECT count(*),count(distinct(cusip,report_date,visible_date)),
          count(*) FILTER(WHERE report_date IS NULL OR visible_date IS NULL OR prior_carry_in IS NULL
          OR cusip IS NULL OR report_date>visible_date OR report_date<DATE {q(min_report)}-INTERVAL 400 DAY
          OR visible_date>DATE {q(hi)} OR prior_carry_in<>(visible_date<DATE {q(lo)})
          OR reported_fund_series IS NULL OR reported_fund_series<0 OR reported_shares IS NULL OR reported_shares<0
          OR reported_lots IS NULL OR reported_lots<0 OR reported_usd_lots IS NULL OR reported_usd_lots<0
          OR reported_usd_lots>reported_lots OR reported_value_usd_partial<0
          OR reported_funds_with_nav_weight IS NULL OR reported_funds_with_nav_weight NOT BETWEEN 0 AND reported_fund_series
          OR (reported_funds_with_nav_weight=0)<>(mean_reported_fund_weight_pct IS NULL))
          FROM {rel}""").fetchone()
        identifiers=[x for (x,) in c.execute(f'SELECT DISTINCT cusip FROM {rel} WHERE cusip IS NOT NULL').fetchall()]
        valid_identifiers=[x for x in identifiers if x!='000000000' and goodcusip(x)]
        bad_cusip=len(identifiers)-len(valid_identifiers)
        if total!=raw['rows'] or total!=unique or total==0 or bad:raise ValueError(f'Public gate validation failed: {total,unique,bad,bad_cusip}')
        import pyarrow as pa
        c.register('valid_identifiers',pa.table({'cusip':pa.array(valid_identifiers,type=pa.string())}))
        quarantine=c.execute(f'SELECT count(*) FROM {rel} ANTI JOIN valid_identifiers USING(cusip)').fetchone()[0]
        if quarantine>=total:raise ValueError('All identifiers excluded')
        # Copy only explicitly typed columns into freshly encoded metadata, never upload or rename input bytes.
        results=[]
        for p in matched:
            target=out/p.name
            valid_rows=c.execute(f'SELECT count(*) FROM read_parquet({q(p)}) SEMI JOIN valid_identifiers USING(cusip)').fetchone()[0]
            if not valid_rows:continue
            projection=','.join(f'CAST({k} AS {v}) AS {k}' for k,v in COLS.items())
            c.execute(f"""COPY (SELECT {projection} FROM read_parquet({q(p)}) SEMI JOIN valid_identifiers USING(cusip) ORDER BY cusip,report_date,visible_date)
                TO {q(target)} (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 32768)""")
            with target.open('rb') as f:digest=hashlib.file_digest(f,'sha256').hexdigest()
            results.append(dict(file=target.name,sha256=digest,bytes=target.stat().st_size,rows=c.execute(f'SELECT count(*) FROM read_parquet({q(target)})').fetchone()[0]))
    if sum(r['rows'] for r in results)!=total-quarantine:raise AssertionError('export row count mismatch')
    report=dict(gate='nport-public-v1',year=year,rows=total-quarantine,source_rows=total,quarantined_invalid_security_rows=quarantine,quarantined_invalid_distinct_identifiers=bad_cusip,source=expected,artifacts=results,source_archives=archives)
    (out/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')
    return report

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('src',type=Path);p.add_argument('out',type=Path);p.add_argument('year',type=int,choices=range(2020,2027))
    a=p.parse_args()
    try: print(json.dumps(export(a.src,a.out,a.year)))
    except Exception as e:
        reasons={
          'Expected nonempty inputs and nonexistent output directory':'path_guard',
          'Missing bounded worker receipt':'missing_worker_receipt',
          'Unexpected production lineage':'production_lineage',
          'Unexpected archive origin':'official_origin',
          'Duplicate archive provenance':'duplicate_origin',
          'Unexpected archive counts':'archive_counts',
          'Incomplete worker archive provenance':'archive_plan',
          'Worker file list conflict':'file_list',
          'Worker file checksum mismatch':'file_checksum',
          'Unapproved column or type':'schema_allowlist',
          'export row count mismatch':'export_count',
        }
        message=str(e)
        reason=reasons.get(message,'internal_error')
        if message.startswith('Unexpected source directory entry'):reason='unexpected_file'
        bounded=re.fullmatch(r'Public gate validation failed: \(([0-9]+), ([0-9]+), ([0-9]+), ([0-9]+)\)',message)
        if bounded:reason='numeric_guard_counts:'+','.join(bounded.groups())
        raise SystemExit(f'Public export rejected [{reason}]. No upload permitted.')

