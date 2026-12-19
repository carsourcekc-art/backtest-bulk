import csv, hashlib, json, sys
from pathlib import Path
root=Path(sys.argv[1])
names=['Original_Field_Review.csv','Original_Field_Coverage_By_Year.csv','Release_Lineage.csv','Release_Lineage_Detail.csv','Coverage_All_Fields.csv','Mapping_Validation.json']
r=json.loads((root/names[-1]).read_text())
assert (r['reviewed'],r['profiled_partitions'],r['profiled_stock_dates'],r['release_lineage_supplied'],r['new_coverage_supplied'])==(949,78,13114055,True,True)
with (root/'Release_Lineage_Detail.csv').open() as f:
 alpha=[(x['original_field'],x['lite_field']) for x in csv.DictReader(f) if x['stage']=='alpha' and x['role']=='blank-only direct fallback']
assert set(alpha)=={('alphadojo_quarter_'+s,'quarter_'+t) for s,t in (('total_operating_revenue','revenue'),('gross_profit_amount','gross_profit'),('eps_basic','eps_basic'),('eps_diluted','eps_diluted'))}
hashes={}
for n in names:
 with (root/n).open('rb') as f: hashes[n]=hashlib.file_digest(f,'sha256').hexdigest()
tmp=root/'MAPPING_READY.tmp'
tmp.write_text(json.dumps({'status':'PASS','original_fields':949,'original_stock_dates':13114055,'physical_original_partitions':78,'alpha_fallback_lineage':alpha,'sha256':hashes},indent=2)+'\n')
tmp.replace(root/'MAPPING_READY.json')
