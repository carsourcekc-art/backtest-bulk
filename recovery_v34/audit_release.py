"""Physical before/after field audit and release manifest; only complete on 78 verified partitions."""
import pathlib,json,csv,collections,argparse
p=pathlib.Path(__file__).parent;a=argparse.ArgumentParser();a.add_argument('--partial',action='store_true');args=a.parse_args()
idx=max(p.glob('Corrected_Progress_*.json'),key=lambda f:int(f.stem.split('_')[-1]));rows=json.loads(idx.read_text());pins=json.loads((p/'Original_And_Preliminary_Pins.json').read_text())
pinmap={x['draft_name']:x for x in pins};assert len(rows)==len({x['file'] for x in rows})
if not args.partial:assert len(rows)==len(pins)==78
output=p/('partial_audit' if args.partial else 'final_audit');output.mkdir(exist_ok=True)
yearrows=collections.Counter();d=collections.defaultdict(lambda:collections.defaultdict(lambda:dict(before=0,after=0,btypes=set(),atypes=set(),bfiles=0,afiles=0)));tot=collections.Counter()
for r in rows:
 f=r['file'];pin=pinmap[f];assert r['verified'] and r['receipt_id'] and r['all_source_rows_explicitly_key_checked'] and r['actual_identity_key_mismatches']==r['actual_news_key_mismatches']==0 and r['original_nonnull_preserved'] and r['unchanged_original_fields_equal']
 b=json.loads((p/'original_coverage'/(pathlib.Path(r['source_name']).stem+'_field_coverage.json')).read_text())
 a=json.loads((p/'coverage'/(pathlib.Path(f).stem+'_field_coverage.json')).read_text())
 assert b['sha']==r['original_source_sha']==pin['source_sha'] and a['sha']==r['output_sha'] and a['rows']==b['rows']==r['rows']==pin['source_rows']
 previous={x['field']:x for x in b['columns']};after={x['field']:x for x in a['columns']};assert set(previous)<=set(after)
 assert len(previous)==r['original_fields'] and len(after)==r['output_fields']
 fills=collections.Counter(r['vendor_field_counts']);fills.update(r['vendor_metadata_counts'])
 for k,v in previous.items():assert after[k]['nonnull']-v['nonnull']==fills[k],(f,k,after[k]['nonnull'],v['nonnull'],fills[k])
 y=f.split('_')[1]
 for yy in (y,'ALL'):
  yearrows[yy]+=r['rows']
  for k,v in previous.items():
   z=d[yy][k];z['before']+=v['nonnull'];z['btypes'].add(v['type']);z['bfiles']+=1
  for k,v in after.items():
   z=d[yy][k];z['after']+=v['nonnull'];z['atypes'].add(v['type']);z['afiles']+=1
 for k in ['rows','output_bytes','matched_sec_numeric','direct_sec_numeric','vendor_numeric','vendor_metadata','recovered_cik','news_events','news_stock_dates','fda_events','insider_filings','insider_dates','bdc_values','bdc_dates','financial_days','vendor_days']:tot[k]+=r.get(k,0)
 tot['original_bytes']+=pin['source_size']
 if r['news_events']>0:assert after['recovery_news_events_json']['nonnull']==r['news_stock_dates']
 assert after['recovery_sec_cik']['nonnull']==r['recovered_cik']
for y in sorted(d,key=lambda x:(x!='ALL',x)):
 assert all(0<=v['before']<=v['after']<=yearrows[y] for v in d[y].values())
if not args.partial:assert tot['rows']==sum(x['source_rows'] for x in pins)==8962397
with (output/'V34_Corrected_Field_Coverage.csv').open('w',newline='') as f:
 fields=['year','field','original_types','updated_types','original_files','updated_files','stock_dates','populated_before','populated_after','missing_before','missing_after','coverage_before_pct','coverage_after_pct','added_nonnull_cells','status'];w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
 for y in sorted(d,key=lambda x:(x!='ALL',x)):
  n=yearrows[y]
  for k in sorted(d['ALL']):
   v=d[y][k];b=v['before'];a=v['after']
   w.writerow(dict(year=y,field=k,original_types=' | '.join(sorted(v['btypes'])),updated_types=' | '.join(sorted(v['atypes'])),original_files=v['bfiles'],updated_files=v['afiles'],stock_dates=n,populated_before=b,populated_after=a,missing_before=n-b,missing_after=n-a,coverage_before_pct=round(100*b/n,6),coverage_after_pct=round(100*a/n,6),added_nonnull_cells=a-b,status='not in this period' if not v['afiles'] else 'new recovery field' if not v['bfiles'] else 'existing blanks filled' if a>b else 'unchanged'))
orig=sum(v['before'] for v in d['ALL'].values());after=sum(v['after'] for v in d['ALL'].values());origfields=sum(v['bfiles']>0 for v in d['ALL'].values());newfields=len(d['ALL'])-origfields
s=dict(partitions=len(rows),complete=len(rows)==len(pins),total_stock_dates=tot['rows'],original_fields=origfields,updated_fields=len(d['ALL']),new_recovery_fields=newfields,original_populated_cells=orig,updated_populated_cells=after,added_populated_cells=after-orig,original_possible_cells_union=tot['rows']*origfields,updated_possible_cells_union=tot['rows']*len(d['ALL']),original_cells_filled=tot['vendor_numeric']+tot['vendor_metadata'],new_fields_populated=after-orig-tot['vendor_numeric']-tot['vendor_metadata'],rows_by_year=dict(yearrows),totals=dict(tot),note='Physical nonnull counts include explicit zero and exclude null. They are not a count of unique facts or evidence of accuracy of inherited fields. Each new value validated against dated source and every original nonnull retained. Original and new physical files independently audited.')
(output/'V34_Corrected_Coverage_Summary.json').write_text(json.dumps(s,indent=2))
(output/'V34_Corrected_Partition_Manifest.json').write_text(json.dumps(sorted(rows,key=lambda r:r['source_name']),indent=2))
print(json.dumps(s,indent=2))
