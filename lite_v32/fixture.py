"""Public, synthetic regression test. No financial data or credentials."""
import csv,hashlib,json,subprocess,sys,tempfile
from pathlib import Path
import duckdb
src=Path(__file__).resolve().parent
with tempfile.TemporaryDirectory() as d:
 p=Path(d);part='Year1_2024_01';f=p/(part+'.parquet')
 c=duckdb.connect()
 c.execute("""CREATE TABLE fixture(ticker VARCHAR,trade_date DATE,close DOUBLE,price_basis VARCHAR,strict_market_cap DOUBLE);
 INSERT INTO fixture VALUES ('MIC', DATE '2024-01-03',20,'raw_unadjusted',100000000),('MEG', DATE '2024-01-03',30,'split_adjusted',260000000000),('GAP',DATE '2024-01-03',40,'split_adjusted',NULL);""")
 c.execute("copy fixture to ? (format parquet)",[str(f)])
 h=hashlib.sha256(f.read_bytes()).hexdigest()
 (p/(part+'.json')).write_text(json.dumps(dict(source_sha=h,sha256=h,rows=3)))
 (p/'index.json').write_text(json.dumps({'partitions':[{'partition':part,'rows':3,'sha256':h}]}))
 c.execute("""CREATE TABLE ev(ticker VARCHAR,trade_date DATE,events VARCHAR,major_count INT,ordinary_count INT,dropped_count INT);
 INSERT INTO ev VALUES ('MIC', DATE '2024-01-03','[{"date":"2024-01-02","category":"major_candidate","headline":"Historical contract award"}]',1,0,0);""")
 c.execute("copy ev to ? (format parquet)",[str(p/'ev.parquet')])
 c.execute("""CREATE TABLE st(ticker VARCHAR,trade_date DATE,structured_events VARCHAR,structured_count INT);
 INSERT INTO st VALUES ('MIC', DATE '2024-01-03','[{"date":"2024-01-02","category":"contract","headline":"Historical contract award"}]',1);""")
 c.execute("copy st to ? (format parquet)",[str(p/'st.parquet')])
 subprocess.run([sys.executable,str(src/'build_month.py'),'--month','2024-01','--index',str(p/'index.json'),'--parts',str(p),'--events',str(p/'ev.parquet'),'--structured',str(p/'st.parquet'),'--out',str(p/'out')],check=True)
 def row(s):
  with (p/'out'/('2024_01_'+s+'.csv')).open() as f:return next(csv.DictReader(f))
 a=row('Nano_Mid'); assert a['close']=='20.0' and len(json.loads(a['events']))==1 and a['major_count']=='1'
 b=row('Large_Mega');assert b['close']=='' and b['market_cap_category']=='Mega'
 assert row('Unresolved')['market_cap']==''
 print('PASS: tiers, missing cap, duplicate event, split price withholding')
