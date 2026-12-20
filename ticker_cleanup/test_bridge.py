import json, pathlib, subprocess, sys, tempfile, unittest
import duckdb
from bridge import sha
class BridgeTest(unittest.TestCase):
 def test_verified_and_ambiguous_edition(self):
  with tempfile.TemporaryDirectory() as t:
   p=pathlib.Path(t); db=duckdb.connect()
   source=p/'a.parquet';db.execute("COPY (SELECT 'T' ticker,DATE '2021-01-01' trade_date,'US1234567890' isin) TO ? (FORMAT PARQUET)",[str(source)])
   idx=p/'idx.json';idx.write_text(json.dumps({'partitions':[dict(partition='a',rows=1,sha256='parent')]}))
   source.with_suffix('.json').write_text(json.dumps(dict(source_sha='parent',sha256=sha(source),rows=1)))
   csv=p/'edition.csv';csv.write_text('ticker,trade_date\nT,2021-01-01\n')
   line=p/'ancestry.json';plan=p/'plan.json';rules=p/'in.csv';out=p/'out.csv'; proof=p/'proof.json'
   rules.write_text('ticker,trade_date,security_id,decision,reason,evidence_source,evidence_asof,evidence_id\nT,2021-01-01,US1234567890,exclude_confirmed,preferred,sec_filing_cover,2021-01-01,doc\n')
   args=[sys.executable,str(pathlib.Path(__file__).with_name('bridge.py')),'--master-index',str(idx),'--projection-dir',str(p),'--edition-plan',str(plan),'--classified',str(rules),'--out',str(out),'--receipt',str(proof)]
   def pin():
    line.write_text(json.dumps(dict(edition='Lite',master_index_sha256=sha(idx),files=[dict(sha256=sha(csv))])))
    plan.write_text(json.dumps(dict(master_index_sha256=sha(idx),editions=[dict(edition='Lite',ancestry_receipt=str(line),ancestry_receipt_sha256=sha(line),files=[dict(path=str(csv),sha256=sha(csv))])])))
   pin(); subprocess.run(args,check=True); self.assertIn('T,2021-01-01,"",exclude_confirmed',out.read_text())
   csv.write_text('ticker,trade_date\nT,2021-01-01\nT,2021-01-01\n');pin()
   self.assertNotEqual(subprocess.run(args,capture_output=True).returncode,0)
if __name__=='__main__':unittest.main()
