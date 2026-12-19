import subprocess,sys,tempfile,unittest
from pathlib import Path
import duckdb

class MarketCapTest(unittest.TestCase):
 def test_interpolation_preservation_and_reuse(self):
  with tempfile.TemporaryDirectory() as root:
   root=Path(root); projected=root/'parts';projected.mkdir()
   c=duckdb.connect()
   c.execute("""
    CREATE TABLE p(ticker VARCHAR,trade_date DATE,isin VARCHAR,sec_cik BIGINT,price_basis VARCHAR,close DOUBLE,strict_market_cap DOUBLE,best_market_cap DOUBLE);
    INSERT INTO p VALUES
     ('ABC','2024-01-02','US0000000011',1,'RAW',4,110000000,NULL),
     ('ABC','2024-01-03','US0000000011',1,'RAW',5,NULL,NULL),
     ('ABC','2024-01-04','US0000000011',1,'RAW',6,NULL,180000000),
     ('ABC','2024-01-05','US0000000022',2,'RAW',1,NULL,NULL),
     ('ABC-PA','2024-01-02',NULL,1,'RAW',25,NULL,NULL),
     ('LATE','2024-01-02',NULL,3,'RAW',3,NULL,NULL),
     ('LATE','2024-01-05',NULL,3,'RAW',4,200000000,NULL),
     ('NONE','2024-01-04',NULL,NULL,'RAW',3,NULL,NULL)""")
   c.execute("COPY p TO ? (FORMAT PARQUET)",[str(projected/'Year1_2024_01.parquet')])
   script=Path(__file__).with_name('expand_caps.py')
   subprocess.run([sys.executable,str(script),'--parts',str(projected),'--out',str(root/'caps'),'--expected-rows','8'],check=True)
   subprocess.run([sys.executable,str(script.with_name('issuer_cap_fallback.py')),'--parts',str(projected),'--base',str(root/'caps'),'--out',str(root/'final'),'--expected-rows','8'],check=True)
   info={(k,d):(cap,quality,category) for k,d,cap,quality,category in c.execute("SELECT ticker,trade_date::VARCHAR,cap,quality,category FROM read_parquet(?)",[str(root/'final/2024_01.parquet')]).fetchall()}
   self.assertEqual(info['ABC','2024-01-02'],(110000000,'verified','Micro'))
   self.assertEqual(info['ABC','2024-01-03'][1:],('interpolated_uses_later_anchor','Micro'))
   self.assertEqual(info['ABC','2024-01-04'],(180000000,'existing_estimate_timing_unverified','Micro'))
   self.assertEqual(info['ABC','2024-01-05'],(None,'unresolved','Unresolved'))
   self.assertEqual(info['ABC-PA','2024-01-02'],(110000000,'issuer_estimate_same_cik','Micro'))
   self.assertEqual(info['LATE','2024-01-02'][1:],('later_anchor_estimate','Micro'))
   self.assertEqual(info['NONE','2024-01-04'],(None,'unresolved','Unresolved'))
if __name__=='__main__': unittest.main()
