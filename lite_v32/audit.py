"""Build coverage and original-field handling reports from independent month receipts."""
import argparse,csv,json,collections
from pathlib import Path

def dump(path,h,records):
 with path.open('w',newline='',encoding='utf-8') as f:
  w=csv.writer(f);w.writerow(h);w.writerows(records)
def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--receipts',type=Path,required=True);p.add_argument('--projections',type=Path,required=True);p.add_argument('--index',type=Path,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args()
 idx=json.loads(a.index.read_text())
 parts=[json.loads(f.read_text()) for f in a.projections.glob('*.json')]
 assert len(parts)==len(idx['partitions']) and {x['source_sha'] for x in parts}=={x['sha256'] for x in idx['partitions']}
 src=sorted({k for x in parts for k in x['source_columns']})
 assert len(src)==idx['unified_fields']
 r=[json.loads(f.read_text()) for f in a.receipts.glob('*.receipt.json')]
 assert len(r)==len({x['partition'][-7:] for x in idx['partitions']}) and all(not x['sample_only'] for x in r)
 assert sum(x['rows'] for x in r)==idx['daily_rows']==sum(y['rows'] for x in r for y in x['totals'])
 fields=r[0]['map'];assert all(fields==z['map'] for z in r)
 by=collections.defaultdict(collections.Counter)
 for x in r:
  for values in x['coverage']:
   g,q,total,earlier=values[:4]; row=dict(zip(x['coverage_columns'][4:],values[4:]));row.update(rows=total,earlier_cap=earlier)
   for key in [(x['month'][:4],g,q),(x['month'][:4],g,'ALL'),(x['month'][:4],'ALL','ALL'),('ALL',g,'ALL'),('ALL','ALL',q),('ALL','ALL','ALL')]:
    by[key].update(row)
 def importance(f):
  if f in {'market_cap','market_cap_category','events','sector','industry','close','quarter_revenue','quarter_eps_diluted','short_interest_pct_shares','float_shares'}:return 'High'
  return 'Medium' if f.startswith(('quarter','shares','sec_insider','annual')) else 'Standard'
 records=[]
 for (y,g,q),z in sorted(by.items()):
  rows=z['rows']
  for f in fields:
   pop=z[f]; before=z.get('before__'+f,0)
   records.append([y,g,q,f,rows,before,round(before/rows*100,4),pop,rows-pop,round(pop/rows*100,4),importance(f)])
 a.out.mkdir(parents=True,exist_ok=True)
 dump(a.out/'Lite_Field_Coverage.csv',['year','market_cap_band','market_cap_quality','field','rows','original_comparator_populated','original_comparator_pct','lite_populated','lite_missing','lite_pct','gap_priority'],records)
 sources=collections.defaultdict(list)
 for f,d in fields.items():
  for col in d['inputs']:sources[col].append(f)
 dump(a.out/'Original_Field_Mapping.csv',['original_field','handling','lite_fields','disposition'],[[s,'Input or evidence' if s in sources else 'Master only','; '.join(sources.get(s,[])),'Retained in original master; not copied directly' if s not in sources else 'See definitions and timing rules in Lite Field Dictionary'] for s in src])
 dump(a.out/'Lite_Field_Dictionary.csv',['lite_field','source_candidates','condition_and_definition'],[[f,'; '.join(k['inputs']),k['rule']] for f,k in fields.items()])
 totals=by['ALL','ALL','ALL'];summary={'source_release':idx['canonical_release'],'source_partitions':len(parts),'calendar_months':len(r),'source_fields':len(src),'lite_fields':len(fields),'source_rows':idx['daily_rows'],'original_parquet_bytes':sum(x['bytes'] for x in idx['partitions']),'lite_monthly_csv_bytes':sum(z['size'] for x in r for z in x['totals']),'monthly_csv_count_including_unresolved':sum(len(x['totals']) for x in r),'market_cap_original_comparator':totals['earlier_cap'],'market_cap_populated':totals['market_cap'],'unresolved_market_cap_rows':totals['rows']-totals['market_cap'],'market_cap_quality_rows':{q:z['rows'] for (y,g,q),z in by.items() if (y,g)==('ALL','ALL') and q!='ALL'},'news_rows_with_recorded_events':totals['events'],'checks':['Expected stock/date count per physical input, month and output CSV','Unique ticker and date key per input and verified output','Verified source and output hashes','No prices with unverified nominal price basis in Lite']}
 (a.out/'Lite_Build_Summary.json').write_text(json.dumps(summary,indent=2)+'\n');print(summary,flush=True)
if __name__=='__main__':main()
