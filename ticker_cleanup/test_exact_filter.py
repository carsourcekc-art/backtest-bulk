"""Synthetic regression tests. No real market or account data."""
from pathlib import Path
import datetime
import gzip
import json
import subprocess
import sys
import tempfile
import unittest
import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path(__file__).parent
HEADER="ticker,trade_date,security_id,decision,reason,evidence_source,evidence_asof,evidence_id\n"
EVIDENCE=HEADER+"ZZNA,2024-03-01,1,exclude_confirmed,fund,dated historical exchange evidence,2024-03-01,ref1\nZZNB,2024-03-01,,separate_residual,residual,sample sources,2024-03-01,ref2\n"
class FilterTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.p=Path(self.tmp.name)
        (self.p/"evidence.csv").write_text(EVIDENCE)
        self.invoke("compile",evidence=self.p/"evidence.csv",decisions=self.p/"map.sqlite")
    def invoke(self,cmd,**args):
        return subprocess.run([sys.executable,str(HERE/"exact_filter.py"),cmd,*sum(([f"--{k.replace('_','-')}",str(v)] for k,v in args.items()),[])],text=True,capture_output=True,check=True)
    def split(self, inp, ext):
        args=dict(input=inp,keep=self.p/("kept."+ext),removed=self.p/("backup."+ext),mask=self.p/"mask.gz")
        self.invoke("split",**args,receipt=self.p/"receipt.json",decisions=self.p/"map.sqlite",ticker_col="ticker",date_col="date",identity_col="security_id",recovery_index=self.p/"index.csv.gz")
        info=json.loads((self.p/"receipt.json").read_text())
        self.assertEqual((info["input_rows"],info["kept_rows"],info["excluded_rows"],info["residual_rows"]),(5,3,1,1))
        self.assertIn("input_row_ordinal",gzip.open(self.p/"index.csv.gz","rt").readline())
        self.invoke("verify",**args)
        restored=self.p/("restored."+ext)
        self.invoke("restore",**args,output=restored)
        return restored,args
    def test_gzip_csv_exact_bytes(self):
        rows=[
          b'\xef\xbb\xbfticker,date,security_id,number,news,volume\r\n',
          b'ZZNA,2024-03-01,1,3.10000000000000001,"line one\r\nline two",0\r\n',
          b'ZZNA,2024-03-01,2,,"literal ""quotes""",0\r\n',
          b'ZZNB,2024-03-01,8,-0,,\r\n',b'ZZNA,2024-03-04,1,1.010,"comma,inside",10\r\n',
          b'QQQ,2024-03-04,9,432.123,,'
        ]
        p=self.p/"original.csv.gz"
        with gzip.open(p,"wb") as f:f.write(b"".join(rows))
        restored,files=self.split(p,"csv.gz")
        self.assertEqual(gzip.open(restored,"rb").read(),b"".join(rows))
        self.assertEqual(gzip.open(files["removed"],"rb").read(),b"".join(rows[i] for i in (0,1,3)))
    def test_parquet_nested_schema_and_order(self):
        schema=pa.schema([pa.field("ticker",pa.string(),nullable=False),pa.field("date",pa.date32()),pa.field("security_id",pa.string()),
             pa.field("series",pa.list_(pa.field("observation",pa.float64()))),
             pa.field("metadata",pa.struct([pa.field("note",pa.string()),pa.field("zero",pa.int16())]))],
             metadata={b"source":b"fixture only"})
        d=datetime.date.fromisoformat("2024-03-01");d2=datetime.date.fromisoformat("2024-03-04")
        tbl=pa.Table.from_arrays([["ZZNA","ZZNA","ZZNB","ZZNA","QQQ"],[d,d,d,d2,d2],["1","2","8","1","9"],
             [[1.0],[float("nan"),None],None,[],[-0.0]], [dict(note="value",zero=0),None,dict(note=None,zero=0),dict(note="",zero=None),None]],schema=schema)
        p=self.p/"original.parquet";pq.write_table(tbl,p,use_compliant_nested_type=False,row_group_size=2)
        restored,_=self.split(p,"parquet")
        self.assertTrue(pq.ParquetFile(restored).schema_arrow.equals(schema,check_metadata=True))
        self.assertEqual(pq.read_table(restored)["security_id"].to_pylist(),["1","2","8","1","9"])
    def test_conflicting_whole_key_aborts(self):
        p=self.p/"bad.csv"
        p.write_text(EVIDENCE+"ZZNA,2024-03-01,,exclude_confirmed,fund,dated historical exchange evidence,2024-03-01,ref1\n")
        x=self.p/"bad.sqlite"
        with self.assertRaises(subprocess.CalledProcessError): self.invoke("compile",evidence=p,decisions=x)
        self.assertFalse(x.exists())
if __name__=="__main__":unittest.main()
