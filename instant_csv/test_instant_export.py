"""Run with python -m unittest test_instant_export.py."""
import csv,tempfile,unittest
from pathlib import Path
from types import SimpleNamespace
import duckdb
from instant_export import one
class TestExport(unittest.TestCase):
 def test_asof_caps_and_news(self):
    with tempfile.TemporaryDirectory() as tmp:
     p=Path(tmp);c=duckdb.connect()
     c.execute(f"""COPY (SELECT * FROM (VALUES
      ('TEST',DATE '2023-08-01',500000000,22.00),
      ('TEST',DATE '2023-08-02',500000000,999.00),
      ('NANO',DATE '2023-08-01',10000000,15.00))
      t(ticker,trade_date,strict_market_cap,close))
     TO '{p/'daily.parquet'}' (FORMAT PARQUET)""")
     c.execute(f"""COPY (SELECT * FROM (VALUES
      ('TEST',DATE '2023-05-03',DATE '2023-05-04','Public eligible news','https://example.com/a','Example'),
      ('TEST',DATE '2023-05-03',DATE '2023-05-04','Public eligible news','https://example.com/a','Other copy'),
      ('TEST',DATE '2023-05-02',DATE '2023-05-03','Outside 90 days','https://example.com/b','Example'),
      ('TEST',DATE '2023-07-30',DATE '2023-08-02','Not eligible yet','https://example.com/c','Example'),
      ('TEST',DATE '2023-08-01',DATE '2023-08-02','Same day blocked','https://example.com/d','Example'))
      t(ticker,public_on,first_screen_date,headline,url,source))
     TO '{p/'news.parquet'}' (FORMAT PARQUET)""")
     summary=one('2023-08-01',SimpleNamespace(parts=str(p/'daily.parquet'),news=str(p/'news.parquet'),out=tmp,max_bytes=100000))
     self.assertEqual(summary['stocks'],1)
     self.assertEqual(summary['news_available'],1)
     with (p/'Backtest_2023-08-01.csv').open() as f:row=next(csv.DictReader(f))
     self.assertEqual(row['cap_group'],'small')
     self.assertEqual(float(row['close']),22)
     self.assertIn('Public eligible news',row['headlines_90d'])
     self.assertNotIn('Not eligible yet',row['headlines_90d'])
     self.assertNotIn('Same day blocked',row['headlines_90d'])
if __name__=='__main__':unittest.main()
