#!/usr/bin/env python3
"""Create standardized news parquet from local archives and saved headline snapshots.

python prepare_news.py feed_manifest.json events_directory
Manifest JSON: {"feeds":[{"paths":"some/*.parquet", "ticker":"ticker",
"date":"published_date", "first":"first_screen_date", "title":"headline",
"url":"url","source":"source","label":"Archive name"}],
"snapshots":["old_daily/*.parquet",{"paths":"current_daily/*.parquet","all_stems":true}], "min_date":"YYYY-MM-DD","max_date":"YYYY-MM-DD"}
Omit first only if explicit publication date is available. The next day is a
conservative earliest eligibility floor and only actual signal sessions are used.
If processing daily snapshots, first availability is at least the snapshot day.
"""
import argparse,json,re
from pathlib import Path
import duckdb

def q(s):return "'"+str(s).replace("'","''")+"'"
def col(s):
    if not re.fullmatch(r'[A-Za-z0-9_]+',s):raise ValueError(s)
    return '"'+s+'"'

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('manifest');p.add_argument('out');a=p.parse_args()
    m=json.loads(Path(a.manifest).read_text())
    c=duckdb.connect(config={'threads':4,'memory_limit':'2850MB','preserve_insertion_order':False,'temp_directory':str(Path(a.out).parent/'news_spill')})
    c.execute("set timezone='UTC'")
    out=Path(a.out);out.mkdir(parents=True,exist_ok=True)
    counter=0;total=0
    lo,hi=q(m['min_date']),q(m['max_date'])
    def insert(relation,ticker,date,first,title,url,source,label):
        relation.create_view('input',replace=True)
        columns=set(relation.columns)
        if not {ticker,date,title}.issubset(columns):return
        def opt(s,default):return col(s) if s in columns else default
        t,d,h=map(col,(ticker,date,title))
        dt=f"try_cast({d} as date)"
        seen=f"try_cast({opt(first,'NULL')} as date)"
        nonlocal counter,total
        SQL=f"""SELECT trim(upper({t})) ticker, {dt} public_on,
           min(greatest({dt}+1,{seen})) first_screen_date,trim(cast({h} as varchar)) headline,try_cast({opt(url,'NULL')} as varchar) url,
           coalesce(nullif(try_cast({opt(source,'NULL')} as varchar),''),{q(label)}) source
        FROM input WHERE {dt} BETWEEN DATE {lo} AND DATE {hi}
           AND nullif(trim(cast({t} as varchar)), '') IS NOT NULL AND length(trim(cast({h} as varchar))) BETWEEN 8 AND 500 GROUP BY 1,2,4,5,6"""
        counter+=1
        dst=out/f'news_{counter:04d}.parquet'
        count=c.execute(f'COPY ({SQL} ORDER BY public_on,ticker) TO {q(dst)} (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 8192)').fetchone()[0]
        total+=count
        print(dst.name,label,count,flush=True)
    for f in m['feeds']:
        r=c.read_parquet(f['paths'],union_by_name=True)
        insert(r,f['ticker'],f['date'],f.get('first'),f['title'],f.get('url'),f.get('source'),f['label'])
    for entry in m.get('snapshots',[]):
        path=entry if isinstance(entry,str) else entry['paths']
        use_all=isinstance(entry,dict) and entry.get('all_stems',False)
        r=c.read_parquet(path,union_by_name=True)
        for stem,end,label in [('latest_news','', 'Saved original news'),('baseline_latest_news','', 'Saved baseline news'),('pre_tickertick_latest_news','', 'Saved earlier news'),('defeatbeta_latest_news','', 'Saved DefeatBeta news'),('tickertick_new_latest','', 'TickerTick snapshot'),('fenrix_new_latest','', 'Fenrix snapshot'),('alphadojo_new_latest','', 'AlphaDojo snapshot')]:
            if not use_all and stem!='latest_news':continue
            insert(r,'ticker',stem+'_date','trade_date',stem+'_title',stem+'_url',stem+'_source',label)
    print('COMPLETE',counter,total,flush=True)
if __name__=='__main__':main()
