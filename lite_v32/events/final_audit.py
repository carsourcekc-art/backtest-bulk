"""Audit private ready event receipts against V32 partition coverage; not a publisher."""
import argparse,json
from pathlib import Path
from prepare import sha
p=argparse.ArgumentParser()
for n in ('index','monthly','coverage'):p.add_argument('--'+n,type=Path,required=True)
a=p.parse_args()
ix=json.loads(a.index.read_text()); assert ix['canonical_release']=='V32'
w={x['partition']:x['rows'] for x in ix['partitions']}
seen={}; counters={}
checks=('spine_rows','event_stock_dates','major','ordinary','dropped','first_session_allocations','missing_ticker_on_first_session')
for r in a.monthly.glob('????_??.json'):
 x=json.loads(r.read_text());assert x['status']=='PASS' and x['event_pool_sha']==sha(a.coverage)
 for k in x['partitions']:
  assert k not in seen and k in w
  seen[k]=r.stem
 assert sum(w[k] for k in x['partitions'])==x['spine_rows']
 assert sum((x[k] or 0) for k in ('major','ordinary','dropped','missing_ticker_on_first_session'))==x['first_session_allocations']
 for c in checks:counters[c]=counters.get(c,0)+(x[c] or 0)
print(json.dumps(dict(status='PASS' if set(seen)==set(w) else 'PARTIAL',months=len(set(seen.values())),
 observed_original_partitions=len(seen),expected_original_partitions=len(w),**counters)))
