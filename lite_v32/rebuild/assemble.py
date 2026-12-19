"""Build identical screening CSV/Parquet pairs using a byte-pinned Lite baseline.

Inputs and receipts must be stored in private space. No external I/O.
"""
import argparse,csv,gzip,hashlib,json,re,shutil,time
from pathlib import Path
import duckdb

GROUPS=('Nano_Mid','Large_Mega','Unresolved')
KEYS=('ticker','trade_date')
LOCK=('market_cap','market_cap_category','market_cap_quality')
TEXT=set(('ticker company exchange sector industry market_cap_category market_cap_quality events').split())
DATES={'trade_date','quarter_public_date','quarter_end'}
EVENTS={'events','major_count','ordinary_count','dropped_count'}

def sha(p):
    with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def ident(s):
    if not re.fullmatch(r'[a-zA-Z_][a-zA-Z_0-9]*',s):raise ValueError('unsafe field identifier')
    return '"'+s+'"'
def lit(s):return "'"+str(s).replace("'","''")+"'"
def atomic_json(p,v):
    t=p.with_suffix('.json.tmp')
    t.write_text(json.dumps(v,default=str,separators=(',',':'))+'\n')
    t.replace(p)
def gzip_verified(p):
    # Transport fallback only. Preserve the exact logical CSV bytes and name.
    n=p.stat().st_size
    h=sha(p)
    gz=p.with_suffix(p.suffix+'.gz')
    tmp=gz.with_suffix('.gz.tmp')
    with p.open('rb') as fin,tmp.open('wb') as raw,gzip.GzipFile(filename='',mode='wb',fileobj=raw,compresslevel=3,mtime=0) as fout:
        shutil.copyfileobj(fin,fout,1<<20)
    with gzip.open(tmp,'rb') as f:
        assert hashlib.file_digest(f,'sha256').hexdigest()==h
    tmp.replace(gz)
    return gz,{'logical_file':p.name,'logical_bytes':n,'logical_sha256':h,'encoding':'gzip'}

def fields_csv(p):
    with p.open(newline='') as f:return next(csv.reader(f))
def read_csv(paths, schema):
    return 'read_csv('+("["+ ",".join(lit(x) for x in paths)+"]")+', header=true, delim=' + lit(',') + ', auto_detect=false, nullstr=' + lit('') + ', allow_quoted_nulls=false, columns={'+','.join(lit(k)+':'+lit(v) for k,v in schema.items())+'})'
def grouped(c,table,fields):
    args=','.join(("count(*) FILTER (WHERE market_cap_category <> 'Unresolved')" if x=='market_cap_category' else 'count('+ident(x)+')') for x in fields)
    return c.execute('SELECT market_cap_category,market_cap_quality,count(*),'+args+' FROM '+table+' GROUP BY 1,2 ORDER BY 1,2').fetchall()
def build(month,baseline,pins,out,config):
    assert re.fullmatch(r'\d{4}_\d{2}',month)
    gates=[]
    for gate in config.get('month_gates',[]):
        if month < gate['from_month']:continue
        ready=Path(gate['path'])/(month+'.json')
        until=time.monotonic()+int(gate.get('max_wait_seconds',600))
        while not ready.is_file() and time.monotonic()<until:time.sleep(4)
        if not ready.is_file():raise RuntimeError(f'{month}: prerequisite source reconciliation not yet frozen')
        gates.append(gate.get('label',ready.parent.name))
    files=[baseline/f'{month}_{k}.csv' for k in GROUPS]
    for f in files:
        assert pins[f.name]['sha256']==sha(f), f'baseline checksum mismatch {f.name}'
    old=fields_csv(files[0])
    assert all(fields_csv(f)==old for f in files)
    types={k:('VARCHAR' if k in TEXT else 'DATE' if k in DATES else 'DOUBLE') for k in old}
    allowed={'VARCHAR','DATE','DOUBLE','BIGINT','INTEGER','BOOLEAN','SMALLINT','UBIGINT','FLOAT','TIMESTAMP','TIMESTAMP WITH TIME ZONE'}
    if set(config['types'].values())-allowed:raise ValueError('invalid overlay datatype')
    types.update({k:v for k,v in config['types'].items() if k not in types})
    cols=list(types)
    assert len(cols)==len(set(cols))
    out.mkdir(parents=True,exist_ok=True)
    with duckdb.connect(config={'threads':1,'memory_limit':'700MB','preserve_insertion_order':False,'temp_directory':str(out/f'work_{month}')}) as c:
        c.execute('CREATE TEMP VIEW old AS SELECT * FROM '+read_csv(files,{k:types[k] for k in old}))
        expected=sum(int(pins[f.name]['rows']) for f in files)
        assert c.execute('SELECT count(*),count(DISTINCT(ticker,trade_date)) FROM old').fetchone()==(expected,expected)
        srcs={}
        joins=[]
        for i,spec in enumerate(config['overlays']):
            f=Path(spec['path'])/(month+'.parquet')
            if spec.get('receipt'):
                until=time.monotonic()+int(spec.get('ready_wait_seconds',0))
                while (not f.is_file() or not f.with_suffix('.json').is_file()) and time.monotonic()<until:time.sleep(2)
                evidence=json.loads(f.with_suffix('.json').read_text())
                h=evidence.get('sha256',evidence.get('output_sha256'))
                assert h==sha(f),(month,'overlay receipt checksum mismatch')
            a=f'ov{i}'
            c.execute(f'CREATE TEMP VIEW {a} AS SELECT * FROM read_parquet({lit(f)})')
            present=[x[0] for x in c.execute('DESCRIBE '+a).fetchall()]
            assert set(KEYS)<=set(present)
            bad=c.execute(f'SELECT count(*),count(DISTINCT(ticker,trade_date)),count(*) FILTER (WHERE ticker IS NULL OR trade_date IS NULL OR strftime(trade_date::DATE,\'%Y_%m\')<>?) FROM {a}',[month]).fetchone()
            assert bad[0]==bad[1] and bad[2]==0,(a,month,bad)
            fields=spec['columns']
            assert set(fields)<=set(present) and not set(fields).intersection((*LOCK,*KEYS))
            joins.append(f'LEFT JOIN {a} ON old.ticker={a}.ticker AND old.trade_date={a}.trade_date::DATE')
            for k in fields:srcs.setdefault(k,[]).append((a,k in spec.get('replace',[])))
        def expr(k):
            values=[(f'CAST({a}.{ident(k)} AS {types[k]})',replace) for a,replace in srcs.get(k,[])]
            before=f'old.{ident(k)}'
            options=[v for v,r in values if r]+([before] if k in old else [])+[v for v,r in values if not r]
            if not options:options=[f'CAST(NULL AS {types[k]})']
            return (f'coalesce({",".join(options)})' if len(options)>1 else options[0])+' AS '+ident(k)
        c.execute('CREATE TEMP TABLE result AS SELECT '+','.join(map(expr,cols))+' FROM old '+' '.join(joins))
        assert c.execute('SELECT count(*),count(DISTINCT(ticker,trade_date)) FROM result').fetchone()==(expected,expected)
        changed=' OR '.join('old.'+ident(k)+' IS DISTINCT FROM result.'+ident(k) for k in LOCK)
        lost=' OR '.join('(old.'+ident(k)+' IS NOT NULL AND result.'+ident(k)+' IS NULL)' for k in old)
        assert c.execute(f'SELECT count(*) FILTER (WHERE {changed}),count(*) FILTER (WHERE {lost}) FROM old JOIN result USING(ticker,trade_date)').fetchone()==(0,0)
        if {'quarter_public_date','quarter_end'}<=set(cols):
            assert c.execute("SELECT count(*) FROM result WHERE quarter_public_date >= trade_date OR quarter_end >= trade_date OR quarter_end>quarter_public_date").fetchone()[0]==0,'invalid quarterly timing'
        event_totals=None
        if 'events' in cols:
            assert c.execute("SELECT count(*) FROM result,json_each(try_cast(events AS JSON)) j WHERE TRY_CAST(j.value->>'date' AS DATE) IS NULL OR TRY_CAST(j.value->>'date' AS DATE)>trade_date").fetchone()[0]==0
            assert c.execute("SELECT count(*) FROM result WHERE ordinary_count>20 OR (events IS NOT NULL AND NOT json_valid(events))").fetchone()[0]==0
            if EVENTS<=set(cols):
                assert c.execute("SELECT count(*) FROM result WHERE events IS NOT NULL AND json_array_length(events) IS DISTINCT FROM major_count+ordinary_count").fetchone()[0]==0 or 'events' not in srcs
                event_totals=c.execute("SELECT coalesce(sum(major_count),0),coalesce(sum(ordinary_count),0) FROM result").fetchone()
            if 'events' in srcs:
                same_event="try_cast(j.value->>'date' AS DATE),trim(j.value->>'headline')"
                assert c.execute(f"""WITH old_events AS (
                  SELECT ticker,trade_date,{same_event} FROM old,json_each(try_cast(events AS JSON)) j),
                new_events AS (SELECT ticker,trade_date,{same_event} FROM result,json_each(try_cast(events AS JSON)) j)
                SELECT count(*) FROM (SELECT * FROM old_events EXCEPT SELECT * FROM new_events)""").fetchone()[0]==0,'prior events missing from replacement'
        before=grouped(c,'old',old)
        after=grouped(c,'result',cols)
        receipt={'month':month,'rows':expected,'columns':types,'old_fields':old,'before':before,'after':after,'event_totals':event_totals,'source_gates':gates,'overlays':[Path(x['path']).name if not x.get('label') else x['label'] for x in config['overlays']],'files':[]}
        for group,clause in zip(GROUPS,["IN ('Nano','Micro','Small','Mid')","IN ('Large','Mega')","='Unresolved'"]):
            prefix=out/f'{month}_{group}'
            parquet=prefix.with_suffix('.parquet'); cp=prefix.with_suffix('.csv')
            pt=parquet.with_suffix('.parquet.tmp'); ct=cp.with_suffix('.csv.tmp')
            v='SELECT * FROM result WHERE market_cap_category '+clause+' ORDER BY trade_date,ticker'
            c.execute('COPY ('+v+') TO ? (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 32768)',[str(pt)])
            c.execute("COPY (SELECT * FROM read_parquet(?) ORDER BY trade_date,ticker) TO ? (FORMAT CSV,HEADER true,DELIMITER ',',NULL '')",[str(pt),str(ct)])
            c.execute(f'CREATE OR REPLACE TEMP VIEW pcheck AS SELECT * FROM read_parquet({lit(pt)})')
            c.execute('CREATE OR REPLACE TEMP VIEW ccheck AS SELECT * FROM '+read_csv([ct],types))
            delta=' OR '.join('p.'+ident(x)+' IS DISTINCT FROM s.'+ident(x) for x in cols if x not in KEYS)
            n,errors=c.execute('SELECT count(*), count(*) FILTER (WHERE p.ticker IS NULL OR s.ticker IS NULL OR '+delta+') FROM pcheck p FULL OUTER JOIN ccheck s USING(ticker,trade_date)').fetchone()
            assert errors==0 and n==int(pins[cp.name]['rows']),(cp.name,n,errors)
            pt.replace(parquet);ct.replace(cp)
            cf=cp
            enc={}
            max_plain=int(config.get('gzip_at_bytes',0))
            if max_plain and cp.stat().st_size>=max_plain:
                cf,enc=gzip_verified(cp);cp.unlink()
            for f in (cf,parquet):
                receipt['files'].append({'file':f.name,'sha256':sha(f),'bytes':f.stat().st_size,'rows':n,**(enc if f==cf else {})})
        assert sum(f['rows'] for f in receipt['files'])==2*expected
        atomic_json(out/f'{month}.receipt.json',receipt)
    return receipt
def pin_index(p):
    with p.open(newline='') as f:return {r['file']:r for r in csv.DictReader(f)}
def main():
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument('--month',required=True)
    for k in ('baseline','pins','out','config'):a.add_argument('--'+k,required=True,type=Path)
    s=a.parse_args()
    r=build(s.month,s.baseline,pin_index(s.pins),s.out,json.loads(s.config.read_text()))
    print(s.month,r['rows'],len(r['columns']),flush=True)
if __name__=='__main__':main()
