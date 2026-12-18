#!/usr/bin/env python3
"""Export compact, point-in-time stock and news CSVs using private local inputs.

pip install duckdb==1.4.3
python instant_export.py --parts "/path/projected/*.parquet" --news /path/events.parquet \
    --dates dates.txt --out /path/output --workers 10

Parts contain daily rows from a trusted master. News columns: ticker, public_on,
first_screen_date, headline, url, source. All input data and outputs stay local.
Dates file: one ISO session date per line. Uses US USD micro ($50M..<300M), small
($300M..<2B), mid ($2B..10B). Excludes nano and verifies dated inputs. Outputs one
CSV per date with cap_group for filtering; only date-of price and known data.
Expiry/lookahead rules: after the selected session close, but only news published
strictly before session date. Dated fundamentals must have been public before it.
The event count is exact within supplied, deduplicated inputs, not market coverage.
If byte budget is hit, all stock rows stay and the displayed headline list is
trimmed; counts distinguish displayed versus available. Missing values stay blank.
"""
import argparse
import concurrent.futures as cf
import csv
import datetime as dt
import gzip
import json
import math
import os
import re
from pathlib import Path

import duckdb

VARS = "ticker trade_date exchange sec_registrant_name open high low close volume dollar_volume relative_volume atr_pct rsi_14_wilder sma_20 sma_50 sma_200 avg_volume_prior_20 strict_market_cap_with_syncster strict_market_cap_with_defeatbeta strict_market_cap best_market_cap best_market_cap_uses_later_data best_market_cap_timing best_market_cap_method syncster_quarter_filed syncster_quarter_period_end syncster_quarter_revenue syncster_quarter_operating_income syncster_quarter_net_income syncster_quarter_eps_diluted syncster_quarter_cash syncster_quarter_long_term_debt alphadojo_quarter_public_on alphadojo_quarter_report_period_end alphadojo_quarter_currency alphadojo_quarter_total_operating_revenue alphadojo_quarter_net_profit_attr_parent alphadojo_quarter_eps_diluted fda_latest_public_date fda_latest_drug fda_latest_evidence_url".split()
TECH = "open high low close volume dollar_volume relative_volume atr_pct rsi_14_wilder sma_20 sma_50 sma_200 avg_volume_prior_20".split()

def scalar(x):
    if x is None:return ''
    if isinstance(x,float):return ('%.8g' % x) if math.isfinite(x) else ''
    if isinstance(x,str):
        x=' '.join(x.split())
        return ("'"+x) if x.startswith(('=','+','-','@')) else x
    return x

# Used only if an upload size budget forces clipping, not to rank stocks.
MAJOR=re.compile(r"\b(?:FDA|phase\s*(?:[23]|II|III)\b|pivotal trial|primary endpoint|breakthrough|merger|to acquire|acquisition|takeover|definitive agreement|contract award|major contract|awarded|milestone payment|wins? contract|strategic partnership|raises? (?:full.year )?guidance|(?:revenue|earnings|profit) (?:surge|jumps?|beats?))",re.I)
EARN=re.compile(r"\b(?:quarter results|quarterly results|earnings|financial results|guidance|clinical|license|partnership|contract|approval|buyback|patent)\b",re.I)
def priority(entry):
    return 2 if MAJOR.search(entry[2]) else 1 if EARN.search(entry[2]) else 0

def dump(path, columns, rows):
    t=path.with_suffix('.tmp')
    with t.open('w',encoding='utf-8',newline='') as f:
        w=csv.writer(f);w.writerow(columns);w.writerows(rows)
    return t

def one(date, args):
    date=dt.date.fromisoformat(date).isoformat()
    c=duckdb.connect(config={'threads':1,'memory_limit':'270MB'})
    base=c.read_parquet(args.parts,union_by_name=True)
    base.create_view('raw')
    expr=','.join(x if x in base.columns else 'NULL AS '+x for x in VARS)
    c.execute(f"""CREATE TEMP TABLE asof_base AS SELECT {expr} FROM raw
      WHERE CAST(trade_date AS DATE)=DATE '{date}' AND ticker IS NOT NULL""")
    if c.execute("SELECT count(*)=count(DISTINCT ticker) AND count(*)>0 FROM asof_base").fetchone()[0] is not True:
        raise ValueError(date+' empty or duplicate stock dates')
    tech=', '.join('"'+x+'"' for x in TECH)
    signal=c.execute(f"""
    WITH caps AS (SELECT *,
        coalesce(try_cast(strict_market_cap_with_syncster AS DOUBLE),try_cast(strict_market_cap_with_defeatbeta AS DOUBLE),try_cast(strict_market_cap AS DOUBLE)) verified_cap,
        CASE WHEN try_cast(best_market_cap_uses_later_data AS BOOL)=false AND best_market_cap_timing IN
        ('Earlier historical observation','Earlier regulatory share disclosure','Same trading date supplied by source')
        THEN try_cast(best_market_cap AS DOUBLE) END opt_cap,
        try_cast(syncster_quarter_filed AS date)<trade_date AND try_cast(syncster_quarter_period_end AS date)<trade_date AS sq,
        try_cast(alphadojo_quarter_public_on AS date)<trade_date AND try_cast(alphadojo_quarter_report_period_end AS date)<trade_date
         AND upper(alphadojo_quarter_currency) IN ('USD','US DOLLAR','US DOLLARS') AS aq
      FROM asof_base),
    priced AS (SELECT *,coalesce(verified_cap,opt_cap) AS market_cap_usd FROM caps)
    SELECT cast(trade_date as date) signal_date,ticker,sec_registrant_name AS issuer,exchange,
       CASE WHEN market_cap_usd<300000000 THEN 'micro' WHEN market_cap_usd<2000000000 THEN 'small' ELSE 'mid' END cap_group,
       round(market_cap_usd)::bigint market_cap_usd,
       CASE WHEN verified_cap IS NOT NULL THEN 'strict master value' ELSE 'dated estimate' END cap_quality,
       {tech},
       CASE WHEN sq THEN syncster_quarter_filed WHEN aq THEN alphadojo_quarter_public_on END quarter_public_date,
       CASE WHEN sq THEN syncster_quarter_period_end WHEN aq THEN alphadojo_quarter_report_period_end END quarter_end,
       CASE WHEN sq THEN 'Syncster SEC filing' WHEN aq THEN 'AlphaDojo dated USD' END quarter_source,
       CASE WHEN sq THEN syncster_quarter_revenue WHEN aq THEN alphadojo_quarter_total_operating_revenue END quarterly_revenue_usd,
       CASE WHEN sq THEN syncster_quarter_net_income WHEN aq THEN alphadojo_quarter_net_profit_attr_parent END quarterly_net_income_usd,
       CASE WHEN sq THEN syncster_quarter_operating_income END quarterly_operating_income_usd,
       CASE WHEN sq THEN syncster_quarter_eps_diluted WHEN aq THEN alphadojo_quarter_eps_diluted END quarterly_diluted_eps,
       CASE WHEN sq THEN syncster_quarter_cash END quarter_cash_usd,
       CASE WHEN sq THEN syncster_quarter_long_term_debt END quarter_long_term_debt_usd,
       CASE WHEN fda_latest_public_date>=trade_date-90 AND fda_latest_public_date<trade_date THEN fda_latest_public_date END FDA_public_date,
       CASE WHEN fda_latest_public_date>=trade_date-90 AND fda_latest_public_date<trade_date THEN fda_latest_drug END FDA_drug,
       CASE WHEN fda_latest_public_date>=trade_date-90 AND fda_latest_public_date<trade_date THEN fda_latest_evidence_url END FDA_url
    FROM priced WHERE market_cap_usd BETWEEN 50000000 AND 10000000000 ORDER BY cap_group,ticker
    """)
    headers=[x[0] for x in signal.description]
    stocks=signal.fetchall()
    if not stocks:raise ValueError(date+' no eligible market caps')
    c.execute("create temp table symbols(ticker varchar)")
    c.executemany("insert into symbols values (?)",[(s[1],) for s in stocks])
    c.read_parquet(args.news).create_view('events')
    news=c.execute(f"""
       SELECT e.ticker,e.public_on,e.headline,nullif(e.url,''),e.source
       FROM events e JOIN symbols s ON e.ticker=s.ticker
       WHERE e.public_on>=DATE '{date}'-90 AND e.public_on<DATE '{date}'
          AND e.first_screen_date<=DATE '{date}' AND e.first_screen_date>e.public_on
          AND nullif(trim(e.headline),'') IS NOT NULL
       ORDER BY e.ticker,e.public_on DESC,(nullif(e.url,'') IS NULL),e.headline,e.source
    """).fetchall()
    hits={}; seen={}; all_stories=[]
    for t,d,h,u,s in news:
        ident=re.sub('[^a-z0-9]+',' ',h.lower()).strip(); url=re.sub(r'^https?://(www\.)?','',(u or '').lower()).split('#')[0].split('?')[0].rstrip('/')
        keys=seen.setdefault(t,(set(),set()))
        if not ident or ident in keys[0] or (url and url in keys[1]):continue
        keys[0].add(ident)
        if url:keys[1].add(url)
        all_stories.append((t,d,h,u,s))
        hits.setdefault(t,[]).append((t,d,h,u,s))
    for stories in hits.values():
        stories.sort(key=priority,reverse=True)
    if getattr(args,'full_news_out',None):
        folder=Path(args.full_news_out);folder.mkdir(parents=True,exist_ok=True)
        target=folder/f'News_{date}.csv.gz'
        temp=target.with_suffix('.tmp')
        with gzip.open(temp,'wt',encoding='utf-8',newline='') as f:
            w=csv.writer(f);w.writerow(['ticker','publication_date','headline','url','source'])
            w.writerows(tuple(map(scalar,row)) for row in all_stories)
        temp.replace(target)
    headers+=['headlines_available_90d','headlines_included_90d','headlines_90d']
    final=Path(args.out)/f'Backtest_{date}.csv'
    limits=(None,60,40,25,15,10,6,3,1,0)
    for limit in limits:
        rows=[]; totals=[0,0]; groups={}
        for st in stocks:
            stories=hits.get(st[1],[])
            chosen=stories if limit is None else stories[:limit]
            totals[0]+=len(stories);totals[1]+=len(chosen)
            groups[st[4]]=groups.get(st[4],0)+1
            rows.append([*map(scalar,st),len(stories),len(chosen),' || '.join(f"{d} | {scalar(h)} | {scalar(s)}"+(f" | {scalar(u)}" if u else '') for _,d,h,u,s in chosen)])
        tmp=dump(final,headers,rows)
        if tmp.stat().st_size<=args.max_bytes:break
    else:raise ValueError(date+' stock rows alone exceed byte limit')
    tmp.replace(final)
    result={'date':date,'stocks':len(stocks),'cap_groups':groups,'news_available':totals[0],'news_included':totals[1],'truncated':totals[0]!=totals[1],'bytes':final.stat().st_size}
    print(json.dumps(result),flush=True)
    return result

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--parts',required=True);p.add_argument('--news',required=True)
    p.add_argument('--dates',required=True);p.add_argument('--out',required=True)
    p.add_argument('--full-news-out',help='Optional folder for all deduplicated eligible stories in per-date gzip CSVs')
    p.add_argument('--workers',type=int,choices=range(1,11),default=10)
    p.add_argument('--max-bytes',type=int,default=4400000)
    a=p.parse_args();out=Path(a.out);out.mkdir(parents=True,exist_ok=True)
    dates=[dt.date.fromisoformat(x.strip()).isoformat() for x in Path(a.dates).read_text().splitlines() if x.strip()];assert len(dates)==len(set(dates))
    rows=[];fail=[]
    with cf.ThreadPoolExecutor(a.workers) as e:
        tasks={e.submit(one,d,a):d for d in dates}
        for f in cf.as_completed(tasks):
            try:rows.append(f.result())
            except Exception as ex:fail.append({'date':tasks[f],'error':str(ex)})
    (out/'validation.json').write_text(json.dumps({'success':sorted(rows,key=lambda it:it['date']),'failed':fail},indent=2)+'\n')
    if fail:raise SystemExit(1)
if __name__=='__main__':main()
