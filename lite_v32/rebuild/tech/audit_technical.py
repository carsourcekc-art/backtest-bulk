"""Validate monthly technical overlay receipts and produce aggregate coverage."""
import argparse, collections, hashlib, json
from pathlib import Path
import duckdb

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--monthly',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    p.add_argument('--expect-rows',type=int,required=True);p.add_argument('--expect-months',type=int,required=True)
    a=p.parse_args();receipts=sorted(a.monthly.glob('????_??.json'))
    assert len(receipts)==a.expect_months
    rows=0; counts=collections.Counter(); factors=collections.Counter(); seen=set(); size=0
    for j in receipts:
        r=json.loads(j.read_text()); f=j.with_suffix('.parquet')
        with f.open('rb') as z: assert hashlib.file_digest(z,'sha256').hexdigest()==r['sha256']
        assert r['month'] not in seen and r['month']==j.stem
        rows+=r['rows']; counts.update(r['filled']); factors.update(r['factor_comparison']); seen.add(r['month']);size+=f.stat().st_size
    assert rows==a.expect_rows
    c=duckdb.connect(config={'threads':1,'memory_limit':'240MB'})
    c.read_parquet([str(j.with_suffix('.parquet')) for j in receipts]).create_view('overlays')
    raw=c.execute("""SELECT count(*),max(close),
       count(*) FILTER(WHERE relative_strength_21d>10000),
       count(*) FILTER(WHERE relative_strength_63d>10000),
       count(*) FILTER(WHERE close<.0001)
       FROM overlays""").fetchall()[0]
    assert raw[0]==rows
    field_names=sorted(counts)
    for n in field_names: assert n.isidentifier()
    observed=c.execute('SELECT '+','.join('count("'+n+'")' for n in field_names)+' FROM overlays').fetchall()[0]
    assert dict(zip(field_names,observed))==dict(counts)
    report={'months':len(receipts),'rows':rows,'populated':dict(counts),
      'coverage_pct':{k:round(v*100/rows,4) for k,v in counts.items()},'price_factor_checks':dict(factors),
      'total_bytes':size,'outlier_audit':dict(zip(('max_nominal_close','rs21_pct_above_10000','rs63_pct_above_10000','nominal_prices_below_0_0001'),raw[1:])),
      'notes':['OHLC reconstructed only from exact eligible split match or labeled raw input. Implausible zero-volume nominal quotes over $10 million are excluded.',
      'Dollar volume derived only when split factor is one; unconfirmed volume conversions are not invented.',
      'Relative strength is 100 times the ratio of stock gross close return to QQQ gross close return minus 100, on exact common sessions with stable historical identity and price basis.',
      'Large price moves are reported separately; their economic meaning in thin trading is not independently verified.']}
    a.out.write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report))
if __name__=='__main__':main()

