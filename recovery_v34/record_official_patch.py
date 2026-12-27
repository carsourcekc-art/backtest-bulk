"""Commit recorded patch to final manifest only after caller independently verified stored Drive SHA and receipt."""
import pathlib,json,hashlib,argparse
p=pathlib.Path(__file__).parent;ap=argparse.ArgumentParser();ap.add_argument('patch_receipt');ap.add_argument('--receipt-id',required=True);ap.add_argument('--stored-sha',required=True);a=ap.parse_args()
r=json.loads(pathlib.Path(a.patch_receipt).read_text());assert r['output_sha']==a.stored_sha and r['all_unchanged_fields_exact'] and r['all_existing_news_events_preserved'] and r['actual_news_key_mismatches']==0
idx=p/'Corrected_Progress_78.json';rows=json.loads(idx.read_text());assert len(rows)==78
base=p/'V34_Base_Corrected_Progress_78.json'
if not base.exists():base.write_text(idx.read_text())
x=next(q for q in rows if q['file']==r['file']);assert x['output_sha']==r['prior_sha'] and x['verified'] and x['rows']==r['rows']
new=json.loads((p/'coverage'/(pathlib.Path(x['file']).stem+'_field_coverage.json')).read_text());assert new['sha']==r['output_sha'] and new['rows']==x['rows']
x['base_corrected_receipt_id']=x.get('base_corrected_receipt_id',x['receipt_id']);x['base_corrected_sha']=x.get('base_corrected_sha',x['output_sha']);x['base_news_event_count']=x.get('base_news_event_count',x['news_events'])
x['output_sha']=r['output_sha'];x['output_bytes']=r['output_bytes'];x['news_events']+=r['added_events'];x['news_stock_dates']+=r['new_news_stock_dates'];x['official_fenrix_added_events']=x.get('official_fenrix_added_events',0)+r['added_events'];x['receipt_id']=a.receipt_id;x['official_fenrix_patch_receipt_id']=a.receipt_id
x['official_fenrix_patch_accessions']=r['accession_assignments']
assert next(c for c in new['columns'] if c['field']=='recovery_news_events_json')['nonnull']==x['news_stock_dates']
tmp=idx.with_suffix('.tmp');tmp.write_text(json.dumps(rows,indent=2));tmp.replace(idx)
print(x['file'],'patched and manifest verified',x['news_events'])
