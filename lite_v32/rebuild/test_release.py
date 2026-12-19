"""Synthetic end-to-end CSV/Parquet, cap lock and coverage tests; no user data."""
import csv,gzip,tempfile,unittest
from pathlib import Path
import duckdb
from assemble import GROUPS,build,sha
from coverage import run
from extract import split_csv

class ReleaseTest(unittest.TestCase):
    def test_file_encodings(self):
        with tempfile.TemporaryDirectory() as z:
            p=Path(z)/'input.csv'
            values=[['ticker','events'],['EX','text, with comma'],['XY','other value']]
            with p.open('w',newline='') as f:csv.writer(f).writerows(values)
            files=split_csv(p,p.with_name('mobile.csv'),40)
            self.assertEqual(len(files),2)
            got=[]
            for f in files:
                self.assertLessEqual(f.stat().st_size,40)
                with f.open(newline='') as fh:
                    r=csv.reader(fh);self.assertEqual(next(r),values[0]);got.extend(r)
            self.assertEqual(got,values[1:])

    def test_release_formats_and_market_cap_invariant(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);base=root/'in';base.mkdir();od=root/'ov';od.mkdir()
            pins={}
            for i,(group,band,cap) in enumerate(zip(GROUPS,('Mid','Mega','Unresolved'),('3000000000.2','200000000001',''))):
                f=base/f'2020_05_{group}.csv'
                with f.open('w',newline='') as fp:
                    w=csv.writer(fp);w.writerow(('ticker','trade_date','market_cap','market_cap_category','market_cap_quality','quarter_revenue','events','ordinary_count'))
                    w.writerow((f'ZZ{i}','2020-05-22',cap,band,'prior_estimate' if cap else 'unresolved','', '[{"date":"2020-05-21","headline":"Example, Inc."}]','1'))
                pins[f.name]={'sha256':sha(f),'rows':1}
            with duckdb.connect() as c:
                c.execute("COPY (SELECT 'ZZ0' ticker, DATE '2020-05-22' trade_date, 25.8 quarter_revenue, 1 major_catalysts_7d) TO ? (FORMAT PARQUET)",[str(od/'2020_05.parquet')])
            cfg={'types':{'major_catalysts_7d':'BIGINT'},'overlays':[{'path':str(od),'columns':['quarter_revenue','major_catalysts_7d']}]}
            r=build('2020_05',base,pins,root/'out',cfg)
            self.assertEqual(len(r['files']),6)
            s=run(root/'audit',root/'out',['2020_05'],3)
            self.assertEqual(s['cap_rows'],2)
            self.assertEqual(s['fields'],9)
            packed=build('2020_05',base,pins,root/'packed',dict(cfg,gzip_at_bytes=1))
            for f in packed['files']:
                if f['file'].endswith('.gz'):
                    with gzip.open(root/'packed'/f['file'],'rb') as stream:
                        self.assertEqual(stream.read(),(root/'out'/f['logical_file']).read_bytes())
            merged=run(root/'packed_audit',root/'packed',['2020_05'],3)
            self.assertEqual(merged['csv_files'],3)
            self.assertEqual(merged['gzip_csv_files'],3)
            with self.assertRaises(AssertionError):
                build('2020_05',base,pins,root/'bad',{'types':{},'overlays':[{'path':str(od),'columns':['market_cap']}]})
            with (base/'2020_05_Nano_Mid.csv').open('a') as f:f.write('tamper')
            with self.assertRaises(AssertionError):build('2020_05',base,pins,root/'bad',cfg)

if __name__=='__main__':unittest.main()
