"""SEC Form 13F partial reported holdings by CUSIP and visible filing date.
One job per filing year (or sequence), with an automatic prior-year bootstrap.
Never interpret reported amounts as beneficial ownership or percentage.
"""
import argparse,datetime as dt,hashlib,json,os,re,shutil,tempfile,zipfile
from pathlib import Path
from collections import Counter
from urllib.parse import urlparse
import duckdb
from bulk import Links,get,SEC

INDEX=SEC+'form-13f-data-sets'
END=dt.date(2026,5,19)
START=dt.date(2020,5,20)
TABLES=('SUBMISSION','COVERPAGE','INFOTABLE')
LIMIT=25*1024*1024
q=lambda s:"'"+str(s).replace("'","''")+"'"
def filename(url):return Path(urlparse(url).path).name
def span(n):
    m=re.match(r'(\d{4})q([1-4])_form13f\.zip$',n,re.I)
    if m:
        y,k=map(int,m.groups()); lo=dt.date(y,1+3*(k-1),1)
        hi=(dt.date(y+1,1,1) if k==4 else dt.date(y,1+3*k,1))-dt.timedelta(days=1)
        return lo,hi
    m=re.match(r'(\d{2}[a-z]{3}\d{4})-(\d{2}[a-z]{3}\d{4})_form13f\.zip$',n,re.I)
    if m:return tuple(dt.datetime.strptime(s,'%d%b%Y').date() for s in m.groups())
    raise ValueError(f'Unrecognized SEC archive label: {n}')

def plan(y):
    p=Links();p.feed(get(INDEX).decode())
    lo=dt.date(y-1,1,1);hi=min(dt.date(y,12,31),END)
    seen={}
    for u in p.urls:
        if urlparse(u).hostname!='www.sec.gov':continue
        n=filename(u)
        try:a,b=span(n)
        except ValueError:continue
        if a<=hi and b>=lo:
            if n in seen and seen[n]!=u:raise ValueError(f'Duplicate origin: {n}')
            seen[n]=u
    if len(seen)<4:raise ValueError('Incomplete SEC archive index')
    # Coverage certificate before HTTP retrieval. The SEC quarterly publication windows cover the whole
    # inclusive filing range, including Dec–Feb windows crossing calendar years.
    ds=lo
    while ds<=hi:
        if not any(a<=ds<=b for a,b in map(span,seen)):
            raise ValueError(f'SEC archive index missing {ds}')
        ds+=dt.timedelta(days=1)
    return sorted(seen.values(), key=lambda u:span(filename(u)))

def retable(path):
    return f"read_csv({q(path)}, delim='\t', header=true, all_varchar=true, quote='', escape='', null_padding=true, strict_mode=false, ignore_errors=false, encoding='utf-8')"

def goodcusip(x):
    if len(x)!=9 or not x[-1].isdigit():return False
    chars='0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ*@#'
    return all(t in chars for t in x) and sum(sum(divmod(chars.index(t)*(1+i%2),10)) for i,t in enumerate(x))%10==0

def archive(c,zpath,scratch,lo,hi):
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        paths={}
        with zipfile.ZipFile(zpath) as z:
            for t in TABLES:
                entries=[m for m in z.namelist() if Path(m).name.upper()==t+'.TSV']
                if len(entries)!=1:raise ValueError(f'{zpath.name}: expected one {t} member')
                dest=Path(tmp)/(t+'.tsv')
                with z.open(entries[0]) as src,dest.open('wb') as out:shutil.copyfileobj(src,out)
                paths[t]=dest
        s,cp,i=(retable(paths[t]) for t in TABLES)
        c.execute(f"""CREATE OR REPLACE TEMP TABLE this_filing AS
        WITH cover AS (
          SELECT DISTINCT accession_number acc,
          coalesce(try_strptime(reportcalendarorquarter,'%d-%b-%Y')::DATE,
                  try_cast(reportcalendarorquarter AS DATE)) cover_period,
          upper(trim(coalesce(amendmenttype,''))) amendment_type,
          try_cast(amendmentno AS integer) amend_no
          FROM {cp}
        ), sub AS (
          SELECT DISTINCT accession_number acc,try_cast(cik AS BIGINT) manager_cik,
          coalesce(try_strptime(filing_date,'%d-%b-%Y')::DATE,try_cast(filing_date AS DATE)) visible_date,
          coalesce(try_strptime(periodofreport,'%d-%b-%Y')::DATE,try_cast(periodofreport AS DATE)) report_period,
          upper(trim(submissiontype)) form FROM {s}
          WHERE upper(trim(submissiontype)) IN ('13F-HR','13F-HR/A')
        ), b AS (
          SELECT DISTINCT sub.*,cover.amend_no,
          CASE WHEN form='13F-HR' AND amendment_type='' THEN 'original'
               WHEN form='13F-HR/A' AND amendment_type LIKE '%RESTATEMENT%' THEN 'restatement'
               WHEN form='13F-HR/A' AND amendment_type LIKE '%NEW HOLDINGS%' THEN 'addition'
               ELSE 'unknown' END amendment_action
          FROM sub JOIN cover USING(acc)
          WHERE manager_cik>0 AND report_period IS NOT NULL AND report_period<=visible_date
          AND (cover_period IS NULL OR cover_period=report_period)
          AND visible_date BETWEEN DATE {q(lo)} AND DATE {q(hi)}
          AND report_period BETWEEN DATE {q(lo)}-100 AND DATE {q(hi)}
          -- Only literal quarter-end institutional reports; odd filing contexts are not coerced.
          AND month(report_period) IN (3,6,9,12) AND report_period=last_day(report_period)
        )
        SELECT * FROM b QUALIFY count(*) OVER(PARTITION BY acc)=1
        """)
        n_filings=c.execute("SELECT count(*) FROM this_filing").fetchone()[0]
        c.execute("""INSERT INTO filings SELECT a.* FROM this_filing a ANTI JOIN filings b USING(acc)""")
        c.execute(f"""CREATE OR REPLACE TEMP TABLE this_positions AS
        WITH raw AS (
          SELECT f.acc,upper(trim(i.cusip)) cusip,upper(trim(titleofclass)) cls,
          try_cast(value AS BIGINT) reported_value,
          try_cast(sshprnamt AS DECIMAL(26,4)) shares,
          coalesce(trim(investmentdiscretion),'') disc,coalesce(trim(othermanager),'') om,
          coalesce(trim(voting_auth_sole),'') vote_s,coalesce(trim(voting_auth_shared),'') vote_h,
          coalesce(trim(voting_auth_none),'') vote_n,
          CASE WHEN f.visible_date<DATE '2023-01-03' THEN 1000 ELSE 1 END value_mult
          FROM {i} i JOIN this_filing f ON f.acc=i.accession_number
          WHERE upper(trim(sshprnamttype))='SH' AND coalesce(trim(putcall),'')=''
          AND regexp_matches(upper(trim(i.cusip)),'^[0-9A-Z*@#]{{8}}[0-9]$')
        ), distinct_lines AS (
          SELECT DISTINCT * FROM raw WHERE reported_value>=0 AND shares>0
        )
        SELECT acc,cusip,bit_or(CASE
          WHEN regexp_matches(coalesce(cls,''),'(^| )(ADR|ADS|GDR)( |$)|DEPOSITARY') THEN 1
          WHEN regexp_matches(coalesce(cls,''),'(^| )(PREF|PFD|PREFERRED)( |$)') THEN 2
          WHEN regexp_matches(coalesce(cls,''),'(^| )(ETF|ETN|FUND|TRUST)( |$)') THEN 4
          WHEN regexp_matches(coalesce(cls,''),'(^| )(COM|COMMON|ORD|ORDINARY)( |$)') THEN 8
          ELSE 16 END)::integer class_bits,
          sum(shares)::DECIMAL(34,4) shares, sum(reported_value::HUGEINT*value_mult)::HUGEINT value_usd
        FROM distinct_lines GROUP BY acc,cusip
        """)
        # Archive windows are disjoint except official boundary duplication; no summing across copies.
        # Detect disagreement at duplicate (accession, CUSIP) and fail rather than quietly pick a copy.
        collisions=c.execute("""SELECT count(*) FROM this_positions a JOIN positions b USING(acc,cusip)
        WHERE a.shares<>b.shares OR a.value_usd<>b.value_usd OR a.class_bits<>b.class_bits""").fetchone()[0]
        if collisions:raise ValueError(f'{zpath.name}: inconsistent repeated position keys {collisions}')
        c.execute("""INSERT INTO positions SELECT a.* FROM this_positions a ANTI JOIN positions b USING(acc,cusip)""")
        return n_filings,c.execute('SELECT count(*) FROM this_positions').fetchone()[0]

def finalize(c,year,out):
    # For a manager/quarter, keep the first original, all explicitly declared resets, then only
    # additions whose CUSIP has not already appeared under the current version. Same-CUSIP additive
    # amendments can be mixed accounts or duplicates; keep them outside aggregate instead of guessing.
    c.execute("""CREATE TEMP TABLE order_filings AS WITH orderable AS (
      SELECT *,count(*) FILTER(WHERE amendment_action='original') OVER (PARTITION BY manager_cik,report_period
        ORDER BY visible_date,amend_no NULLS FIRST,acc ROWS UNBOUNDED PRECEDING) originals
      FROM filings WHERE amendment_action<>'unknown'
      ), regular AS (
       SELECT *,
        row_number() OVER (PARTITION BY manager_cik,report_period ORDER BY visible_date,coalesce(amend_no,0),acc) seq
       FROM orderable WHERE (amendment_action<>'original' OR originals=1)
      ), state AS (
       SELECT *, max(CASE WHEN amendment_action IN ('original','restatement') THEN seq END)
        OVER(PARTITION BY manager_cik,report_period ORDER BY seq ROWS UNBOUNDED PRECEDING) reset_seq
       FROM regular
      )
      SELECT * FROM state""")
    c.execute("""CREATE TEMP TABLE next_reset AS SELECT manager_cik,report_period,seq,
       lead(visible_date) OVER(PARTITION BY manager_cik,report_period ORDER BY seq) expire_on
       FROM order_filings WHERE amendment_action IN ('original','restatement')""")
    c.execute("""CREATE TEMP TABLE distinct_cusip AS SELECT DISTINCT cusip FROM positions""")
    import pyarrow as pa
    c.register('valid_cusip_in',pa.table({'cusip':pa.array([j[0] for j in c.execute('SELECT cusip FROM distinct_cusip').fetchall() if goodcusip(j[0])],type=pa.string())}))
    c.execute("""CREATE TEMP TABLE active_positions AS 
      SELECT f.manager_cik,f.report_period,f.visible_date,r.expire_on,p.cusip,p.class_bits,p.shares,p.value_usd,
        row_number() OVER(PARTITION BY f.manager_cik,f.report_period,f.reset_seq,p.cusip ORDER BY f.seq) item_rank
      FROM order_filings f JOIN positions p USING(acc)
      JOIN valid_cusip_in v USING(cusip)
      JOIN next_reset r ON r.manager_cik=f.manager_cik AND r.report_period=f.report_period AND r.seq=f.reset_seq
      """)
    omitted=c.execute("SELECT count(*) FROM active_positions WHERE item_rank>1").fetchone()[0]
    c.execute("""CREATE TEMP TABLE changes AS WITH events AS (
      SELECT report_period,visible_date,cusip,1 managers,shares,value_usd,class_bits FROM active_positions WHERE item_rank=1
      UNION ALL SELECT report_period,expire_on,cusip,-1,-shares,-value_usd,class_bits FROM active_positions WHERE item_rank=1 AND expire_on IS NOT NULL
    ), per_date AS (
      SELECT report_period,visible_date,cusip,sum(managers) managers,sum(shares) shares,sum(value_usd) value_usd,
       sum(CASE WHEN (class_bits&1)>0 THEN managers ELSE 0 END) relative_adr,
       sum(CASE WHEN (class_bits&2)>0 THEN managers ELSE 0 END) relative_preferred,
       sum(CASE WHEN (class_bits&4)>0 THEN managers ELSE 0 END) relative_fund,
       sum(CASE WHEN (class_bits&8)>0 THEN managers ELSE 0 END) relative_common
      FROM events GROUP BY 1,2,3
    ), snapshots AS (
     SELECT report_period,visible_date,cusip,sum(managers) OVER w AS report_manager_ciks,
      sum(shares) OVER w AS shares_reported,sum(value_usd) OVER w AS reported_value_usd,
      sum(relative_adr) OVER w AS adr,sum(relative_preferred) OVER w AS preferred,
      sum(relative_fund) OVER w AS fund,sum(relative_common) OVER w AS common
     FROM per_date WINDOW w AS(PARTITION BY report_period,cusip ORDER BY visible_date ROWS UNBOUNDED PRECEDING)
    )
    SELECT report_period,visible_date,cusip,
      CASE WHEN report_manager_ciks=0 THEN 'no_active_positions'
       WHEN (adr>0)::integer+(preferred>0)::integer+(fund>0)::integer+(common>0)::integer>1 THEN 'mixed_filing_labels'
       WHEN adr>0 THEN 'depositary_receipt' WHEN preferred>0 THEN 'preferred'
       WHEN fund>0 THEN 'fund_or_trust' WHEN common>0 THEN 'common_or_ordinary' ELSE 'other_reported_shares'
      END inferred_class,
      report_manager_ciks::integer report_manager_ciks,
      shares_reported::DECIMAL(34,4) shares_reported,reported_value_usd::HUGEINT reported_value_usd
    FROM snapshots
    """)
    lo=max(dt.date(year,1,1),START);hi=min(dt.date(year,12,31),END)
    # Include a per-year carry-in record stamped at the beginning of this extraction when there was
    # no event that day: emitted visible date is the original source date, and role is explicit.
    c.execute(f"""CREATE TEMP TABLE published AS WITH in_year AS (
      SELECT *,false AS prior_carry_in FROM changes WHERE visible_date BETWEEN DATE {q(lo)} AND DATE {q(hi)}
    ), carry AS (
      SELECT *,true AS prior_carry_in FROM changes WHERE visible_date<DATE {q(lo)}
      QUALIFY row_number() OVER(PARTITION BY report_period,cusip ORDER BY visible_date DESC)=1
    ) SELECT * FROM in_year UNION ALL SELECT * FROM carry""")
    n,bad,nd=c.execute("""SELECT count(*),count(*) FILTER(WHERE report_manager_ciks<0 OR shares_reported<0 OR reported_value_usd<0 OR report_period>visible_date),
       count(DISTINCT (report_period,visible_date,cusip)) FROM published""").fetchone()
    if n!=nd or bad or not n:raise ValueError(f'Invalid report snapshot keys: {(n,bad,nd)}')
    # Split deterministically by CUSIP if necessary. No dataset rows dropped to meet transport limits.
    n_parts=1; files=[]
    while True:
      paths=[]
      for part in range(n_parts):
        dest=out/f'Form13F_Reported_Positions_FilingYear{year}_part{part+1:02d}.parquet'
        c.execute(f"""COPY (SELECT * FROM published WHERE hash(cusip)%{n_parts}={part}
             ORDER BY cusip,report_period,visible_date) TO {q(dest)} (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 32768)""")
        paths.append(dest)
      if max(p.stat().st_size for p in paths)<=LIMIT:break
      for p in paths:p.unlink()
      n_parts*=2
    actual=0
    for d in paths:
      count=c.execute(f'SELECT count(*) FROM read_parquet({q(d)})').fetchone()[0];actual+=count
      with d.open('rb') as f:h=hashlib.file_digest(f,'sha256').hexdigest()
      files.append(dict(file=d.name,size=d.stat().st_size,sha256=h,rows=count))
    if actual!=n:raise ValueError('output row count mismatch')
    states=dict(c.execute('SELECT amendment_action,count(*) FROM filings GROUP BY 1').fetchall())
    return dict(files=files,rows=n,reported_action_counts=states,overlapping_amendment_security_rows_withheld=omitted,
      orphan_additions_without_a_known_reset=c.execute("SELECT count(*) FROM order_filings WHERE amendment_action='addition' AND reset_seq IS NULL").fetchone()[0],
      carry_in_count=c.execute("SELECT count(*) FROM published WHERE prior_carry_in").fetchone()[0],
      scope='Partial reported positions by filer CIK; not beneficial owners, ownership percentage, or all institutions. Excludes put/call, principal debt, ambiguous identifiers/filings and unknown amendments. Across annual lanes deduplicate equal CUSIP/period/date; prefer non-carry and its filing-year lane; do not sum. A filing date is only available at later sessions.',
      report_period_coverage='Current and preceding filing-year cohort; bootstrap prior filing year, plus older report quarters only if their root is observed in the loaded archives. Restatements replace and same-CUSIP additive amendments are held out.')

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('year',type=int);p.add_argument('--out',type=Path,required=True);p.add_argument('--scratch',type=Path)
    p.add_argument('--archives',nargs='+',type=Path,help='offline fixture/test archives; receipt explicitly incomplete')
    a=p.parse_args(); y=a.year
    if not 2020<=y<=2026:raise ValueError('year out of scope')
    a.out.mkdir(parents=True,exist_ok=True)
    scratch=a.scratch or a.out
    scratch.mkdir(parents=True,exist_ok=True)
    urls=plan(y) if not a.archives else []
    hi=min(dt.date(y,12,31),END);lo=dt.date(y-1,1,1)
    receipts=[]
    with tempfile.TemporaryDirectory(prefix='form13f-',dir=scratch) as tmp:
      with duckdb.connect(str(Path(tmp)/'stage.duckdb'),config={'threads':2,'memory_limit':'2400MB','preserve_insertion_order':False,'temp_directory':str(Path(tmp)/'spill')}) as c:
       c.execute("""CREATE TABLE filings(acc VARCHAR,manager_cik BIGINT,visible_date DATE,report_period DATE,form VARCHAR,amend_no INTEGER,amendment_action VARCHAR);
       CREATE TABLE positions(acc VARCHAR,cusip VARCHAR,class_bits INTEGER,shares DECIMAL(34,4),value_usd HUGEINT)""")
       for variant in (a.archives or urls):
         if isinstance(variant,Path):
          z=variant;origin=z.name
          with z.open('rb') as f:sha=hashlib.file_digest(f,'sha256').hexdigest()
         else:
          origin=variant;z=Path(tmp)/filename(variant);sha=get(variant,z)
         ff,pp=archive(c,z,tmp,lo,hi)
         receipts.append(dict(origin=origin,sha256=sha,admitted_filings=ff,position_rows=pp))
         print(y,filename(origin),ff,pp,flush=True)
         if not a.archives:z.unlink()
       result=finalize(c,y,a.out)
    report=dict(status='PASS',filing_year=y,scope_complete=not bool(a.archives),archive_receipts=receipts,**result)
    (a.out/f'Form13F_FilingYear{y}_Validation.json').write_text(json.dumps(report,indent=2))
    print(y,report['rows'],'validated report updates',flush=True)
if __name__=='__main__': main()
