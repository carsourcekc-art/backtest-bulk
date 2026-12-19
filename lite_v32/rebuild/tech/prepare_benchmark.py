"""Prepare a public QQQ price-only benchmark using one bulk chart response."""
import argparse,csv,datetime as d,hashlib,json,urllib.request
from pathlib import Path
from zoneinfo import ZoneInfo

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--start',default='2019-12-01')
    p.add_argument('--end',default='2026-05-27')
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args()
    ts=lambda s:int(d.datetime.fromisoformat(s).replace(tzinfo=d.timezone.utc).timestamp())
    url=f'https://query1.finance.yahoo.com/v8/finance/chart/QQQ?period1={ts(a.start)}&period2={ts(a.end)}&interval=1d&events=splits'
    req=urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0'})
    b=urllib.request.urlopen(req,timeout=45).read()
    z=json.loads(b)['chart']['result'][0]
    assert z['meta']['symbol']=='QQQ' and z['meta']['currency']=='USD' and z['meta']['dataGranularity']=='1d'
    assert not z.get('events',{}).get('splits'), 'Benchmark price series includes a split; investigate basis before use'
    ny=ZoneInfo('America/New_York')
    dates=[d.datetime.fromtimestamp(t,tz=ny).date() for t in z['timestamp']]
    assert sorted(set(dates))==dates
    price=z['indicators']['quote'][0]['close']
    assert len(price)==len(dates) and all(v is not None and v>0 for v in price)
    with a.out.open('w',newline='') as f:
        w=csv.writer(f);w.writerow(('trade_date','close'));w.writerows(zip(dates,price))
    a.out.with_suffix('.source.json').write_text(json.dumps({'url':url,'response_sha256':hashlib.sha256(b).hexdigest(),'rows':len(dates),'first':str(dates[0]),'last':str(dates[-1]),'split_count':0,'csv_sha256':hashlib.sha256(a.out.read_bytes()).hexdigest()},indent=2)+'\n')
if __name__=='__main__': main()

