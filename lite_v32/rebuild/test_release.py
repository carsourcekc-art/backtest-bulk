"""Synthetic end-to-end CSV/Parquet, cap lock and coverage tests; no user data."""
import csv,tempfile,unittest
from pathlib import Path
import duckdb
from assemble import GROUPS,build,sha
from coverage import run

class ReleaseTest(unittest.TestCase):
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
            with self.assertRaises(AssertionError):
                build('2020_05',base,pins,root/'bad',{'types':{},'overlays':[{'path':str(od),'columns':['market_cap']}]})
            with (base/'2020_05_Nano_Mid.csv').open('a') as f:f.write('tamper')
            with self.assertRaises(AssertionError):build('2020_05',base,pins,root/'bad',cfg)

if __name__=='__main__':unittest.main()
