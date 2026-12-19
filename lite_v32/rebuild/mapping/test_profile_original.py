import hashlib
import tempfile
import unittest
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import profile_original as source
class Tests(unittest.TestCase):
 def test_populated_and_hash(self):
  with tempfile.TemporaryDirectory() as p:
   d=Path(p); data=d/'input.parquet';out=d/'out.json'
   source.FUND_DIR=d/'nonexistent';source.EVENTS_DIR=d/'nonexistent'
   tbl=pa.table({'ticker':['ABC',' ','DEF',None], 'overall':[0.,float('nan'),None,float('inf')], 'source_ids':[[1],None,[],[None]]})
   pq.write_table(tbl,data)
   args={'partition':'fixture','rows':4,'fields':3,'sha256':hashlib.sha256(data.read_bytes()).hexdigest()}
   res=source.run(data,out,args)
   self.assertEqual(res['nonnull'],{'ticker':3,'overall':3,'source_ids':3})
   self.assertEqual(res['populated'],{'ticker':2,'overall':1,'source_ids':2})
   bad=dict(args);bad['sha256']='0'*64
   with self.assertRaisesRegex(ValueError,'checksum'):
    source.run(data,out,bad)
if __name__=='__main__':unittest.main()
