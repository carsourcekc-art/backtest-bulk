import csv, os, pathlib, subprocess, sys, tempfile, unittest
import duckdb
class Classifier(unittest.TestCase):
    def test_exact_proof_keep_conflicts_protected_unknown(self):
        with tempfile.TemporaryDirectory() as t:
            t=pathlib.Path(t); db=duckdb.connect()
            db.execute("""CREATE TABLE x(ticker VARCHAR,trade_date DATE,isin VARCHAR,exchange VARCHAR);
            INSERT INTO x VALUES ('P','2022-01-10','US1234567890','NYSE'),('P','2022-01-11','US1234567891','NYSE'),
            ('W','2022-01-10',NULL,NULL),('QQQ','2022-01-10','US1234567890','NASDAQ'),
            ('T','2022-01-10','US1234567890','NYSE'),('T','2022-01-10','US1234567891','NYSE'),
            ('X','2022-01-10','US1234567890','OTC'),('Y','2022-01-10','US1234567890','NYSE');""")
            db.execute("COPY x TO ? (FORMAT PARQUET)", [str(t/'x.pq')])
            def ev(x,k,s,exc='false'):return [x,'US1234567890',k,'2022-01-10','2022-01-10','2022-01-10','evidence',s,exc,'true']
            with (t/'src.csv').open('w') as f:
                w=csv.writer(f);w.writerow('ticker security_id kind from_date to_date evidence_asof evidence_id source exclusive completed_history'.split())
                w.writerows([ev(x,'preferred','sec_filing_cover') for x in ('P','W','QQQ','T')]+[ev(x,'otc_only','finra_otc_interval','true') for x in ('X','Y')])
            subprocess.run([sys.executable,str(pathlib.Path(__file__).with_name('classify.py')),'--master-projection',str(t/'x.pq'),'--dated-evidence',str(t/'src.csv'),'--out',str(t/'out.csv'),'--proof',str(t/'proof.json')],check=True)
            with (t/'out.csv').open() as f:r=list(csv.DictReader(f))
            self.assertEqual([(x['ticker'],x['reason']) for x in r],[('P','preferred'),('X','otc_only')])
if __name__=='__main__':unittest.main()
