"""Synthetic offline check of historical split reconstruction and benchmark endpoints."""
import datetime as dt, hashlib, json, subprocess, sys, tempfile, unittest
from pathlib import Path
import duckdb
HERE=Path(__file__).resolve().parent

class TechnicalRecovery(unittest.TestCase):
    def test_split_relative_and_invalid_zero_volume_mark(self):
        with tempfile.TemporaryDirectory() as t:
            d=Path(t); parts=d/'p'; parts.mkdir()
            c=duckdb.connect()
            c.execute("create table t(ticker varchar,trade_date date,price_basis varchar,open double,high double,low double,close double,volume bigint,isin varchar,sec_cik bigint)")
            c.execute("create table s(ticker varchar,trade_date date,historical_close_basis double,historical_price_split_factor double)")
            start=dt.date(2021,11,1); end=dt.date(2022,4,30); split=dt.date(2022,3,1)
            days=[start+dt.timedelta(days=n) for n in range((end-start).days+1) if (start+dt.timedelta(days=n)).weekday()<5]
            bad=dt.date(2022,3,4)
            source=[]; factors=[]
            for n,day in enumerate(days):
                k=2.0 if day<split else 1.0; price=20+n/100
                source.append(('X',day,'split_adjusted',price,price,price,price,500,'US000000X001',1))
                factors.append(('X',day,price*k,k))
                if day==bad:
                    source.append(('BAD',day,'split_adjusted',1e9,1e9,1e9,1e9,0,'US000000B001',2))
                    factors.append(('BAD',day,1e9,1.0))
            c.executemany('insert into t values (?,?,?,?,?,?,?,?,?,?)',source)
            c.executemany('insert into s values (?,?,?,?)',factors)
            c.execute("COPY s TO ? (FORMAT PARQUET)",[str(d/'s.parquet')])
            for month in sorted({str(x)[:7] for x in days}):
                path=parts/('Year1_'+month.replace('-','_')+'.parquet')
                c.execute("COPY (SELECT * FROM t WHERE strftime(trade_date,'%Y-%m')=?) TO ? (FORMAT PARQUET)",[month,str(path)])
                path.with_suffix('.json').write_text(json.dumps({'rows':sum(str(r[1]).startswith(month) for r in source),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}))
            qqq=d/'qqq.csv';qqq.write_text('trade_date,close\n'+''.join(f'{day},50\n' for day in days))
            def run():
                subprocess.run([sys.executable,str(HERE/'recover_technical.py'),'--parts',str(parts),'--splits',str(d/'s.parquet'),
                     '--benchmark',str(qqq),'--out',str(d/'out'),'--month','2022_03'],check=True)
            run()
            f=d/'out'/'2022_03.parquet'
            c.read_parquet(str(f)).create_view('o')
            dates=c.execute("SELECT close,dollar_volume,relative_strength_21d,relative_strength_63d FROM o WHERE ticker='X' AND trade_date=DATE '2022-03-01'").fetchall()
            i=days.index(split);px=20+i/100
            self.assertAlmostEqual(dates[0][0],px)
            self.assertAlmostEqual(dates[0][1],px*500)
            self.assertAlmostEqual(dates[0][2],100*(px/(20+(i-21)/100)-1))
            self.assertAlmostEqual(dates[0][3],100*(px/(20+(i-63)/100)-1))
            self.assertEqual(c.execute("SELECT close,open,dollar_volume FROM o WHERE ticker='BAD'").fetchall(),[(None,None,None)])
            snapshot=hashlib.sha256(f.read_bytes()).hexdigest()
            qqq.write_text('trade_date,close\n'+''.join(f'{day},{1000 if day.month==4 else 50}\n' for day in days))
            run()
            self.assertEqual(hashlib.sha256(f.read_bytes()).hexdigest(),snapshot)

if __name__=='__main__':unittest.main()

