import csv,hashlib,json,pathlib,subprocess,sys,tempfile,unittest
from eligibility_types import types
class Tests(unittest.TestCase):
 def test_explicit(self):
  self.assertEqual(types('Example Inc 5.5% Senior Notes due 2030'),'other_noncommon');self.assertEqual(types('Example Acquisition Corp Units'),'warrants_rights_units');self.assertEqual(types('Example Inc Preferred Stock'),'preferred');self.assertEqual(types('Example Municipal Income Fund Common Stock'),'fund_etf')
 def test_protected_type(self):
  self.assertIsNone(types('Preferred Bank Common Stock'));self.assertIsNone(types('Example Inc American Depositary Shares each representing the right to receive 3 Ordinary Shares'));self.assertIsNone(types('Example Acquisition Corp Class A Ordinary Shares'))
 def test_exact_filter_abcd(self):
  root=pathlib.Path(__file__).parent
  with tempfile.TemporaryDirectory() as tmp:
   d=pathlib.Path(tmp);src=d/'original.csv';src.write_bytes(b'ticker,trade_date,value\r\nAA,2024-01-02,"x,y"\r\nBB,2024-01-02,3\r\nCC,2024-01-02,\r\n');e=d/'evidence.csv';e.write_text('ticker,trade_date,security_id,decision,reason,evidence_source,evidence_asof,evidence_id\nBB,2024-01-02,,exclude_confirmed,synthetic,synthetic,2024-01-02,test\n');m=d/'m.sqlite';keep=d/'keep.csv';removed=d/'removed.csv';mask=d/'mask.gz';receipt=d/'receipt.json'
   def call(*args):return subprocess.check_output([sys.executable,*map(str,args)],text=True)
   call(root/'exact_filter.py','compile','--evidence',e,'--decisions',m);call(root/'exact_filter.py','split','--input',src,'--keep',keep,'--removed',removed,'--mask',mask,'--receipt',receipt,'--decisions',m,'--ticker-col','ticker','--date-col','trade_date');self.assertEqual(json.load(open(receipt))['kept_rows'],2)
   r=json.loads(call(root/'split_filtered_abcd.py','--input',keep,'--out',d/'abcd','--name','x.csv'));self.assertEqual(sum(v['rows'] for v in r['groups'].values()),2)
if __name__=='__main__':unittest.main()
