"""Repair only SEC BDC tables that failed the earlier strict TSV parser.
Retain all correctly structured rows and every malformed raw record in a separate quarantine.
Never guess shifted financial fields. Pin original public archive hashes.
"""
import csv,hashlib,io,json,sys,tempfile,zipfile
from pathlib import Path,PurePosixPath
import pyarrow as pa,pyarrow.parquet as pq
import bulk
CFG={
  "2024q1_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2024q1_bdc.zip",
    "sha": "3171fa9247641dcaa19702211992c26b24f26b9ebbaf6e902bd05202e4737108",
    "tables": [
      "NUM",
      "SOI"
    ]
  },
  "2024q2_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2024q2_bdc.zip",
    "sha": "9c4c3c8ef93d9b20926e856b25ac3014715c791564fdc2424bbefaad5d71bcfb",
    "tables": [
      "NUM",
      "SOI",
      "TXT"
    ]
  },
  "2024q3_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2024q3_bdc.zip",
    "sha": "0c41287c8837a751b5616291a5dc490474774d0256303b7f3be9ac8a2360ed6d",
    "tables": [
      "NUM",
      "SOI",
      "TXT"
    ]
  },
  "2024q4_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2024q4_bdc.zip",
    "sha": "0ad75421aa10cafa8ac89435a35e811b83de76523ff6c12d3826cd7b01984ffc",
    "tables": [
      "NUM",
      "SOI",
      "TXT"
    ]
  },
  "2025q1_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2025q1_bdc.zip",
    "sha": "902879787e2d63ebd8ff4d58483ed39fc983ddae102a29792ff6ff974bc09bee",
    "tables": [
      "NUM",
      "SOI",
      "TXT"
    ]
  },
  "2025q2_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2025q2_bdc.zip",
    "sha": "753095e2c02ae6dae3d686390fd69fa2845e7873fa26fa425321d4a5807e6e9b",
    "tables": [
      "NUM",
      "SOI",
      "TXT"
    ]
  },
  "2025q3_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2025q3_bdc.zip",
    "sha": "8cd0e04ebbce488bb408fa6b255f6cf96c41fadae3326c6804a56018bae8639d",
    "tables": [
      "NUM",
      "SOI",
      "TXT"
    ]
  },
  "2025q4_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2025q4_bdc.zip",
    "sha": "2c1075357a5939f05689809b7c22957863287088c16ad8feddcc4c149cdebfc8",
    "tables": [
      "NUM",
      "SOI",
      "TXT"
    ]
  },
  "2026_03_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2026_03_bdc.zip",
    "sha": "1922e6476e5a1c0c7b1f3953e296daaeed2655b9b0bd2214099cd6284576e135",
    "tables": [
      "NUM"
    ]
  },
  "2026_05_bdc.zip": {
    "url": "https://www.sec.gov/files/datastandardsinnovation/data/business-development-company-bdc-data-sets/2026_05_bdc.zip",
    "sha": "103640a5a5bd7e2171bf535ecb0dff5f694a4de25f0b669db7a2e91a01c6d80a",
    "tables": [
      "NUM",
      "SOI"
    ]
  }
}
# JSON literal above contains strings/lists only; intentionally public SEC URL/hash/table manifest.
def parse_table(z,member,dest,quarantine):
    csv.field_size_limit(30*1024*1024)
    valid=bad=0;chunk=[];badrows=[]
    with z.open(member) as fh:
        rd=csv.reader(io.TextIOWrapper(fh,encoding="utf-8-sig",errors="strict",newline=""),delimiter="\t",quoting=csv.QUOTE_NONE)
        names=next(rd)
        if not names or len(set(names))!=len(names):raise ValueError("Invalid header")
        schema=pa.schema([(c,pa.string()) for c in names])
        qschema=pa.schema([("source_line",pa.int64()),("expected_fields",pa.int32()),("observed_fields",pa.int32()),("raw_fields_json",pa.string())])
        with pq.ParquetWriter(dest,schema,compression="zstd") as writer,pq.ParquetWriter(quarantine,qschema,compression="zstd") as qw:
            for number,row in enumerate(rd,start=2):
                if len(row)==len(names):
                    chunk.append(row);valid+=1
                    if len(chunk)==10000:writer.write_table(pa.Table.from_arrays(list(map(list,zip(*chunk))),schema=schema));chunk.clear()
                else:
                    badrows.append(dict(source_line=number,expected_fields=len(names),observed_fields=len(row),raw_fields_json=json.dumps(row,ensure_ascii=False)));bad+=1
                    if len(badrows)==10000:qw.write_table(pa.Table.from_pylist(badrows,schema=qschema));badrows.clear()
            if chunk:writer.write_table(pa.Table.from_arrays(list(map(list,zip(*chunk))),schema=schema))
            if badrows:qw.write_table(pa.Table.from_pylist(badrows,schema=qschema))
    assert pq.ParquetFile(dest).metadata.num_rows==valid and pq.ParquetFile(quarantine).metadata.num_rows==bad
    return {"valid":valid,"quarantined":bad,"total":valid+bad,"columns":names,"output":dest.name,"quarantine":quarantine.name,"sha":hashlib.sha256(dest.read_bytes()).hexdigest(),"quarantine_sha":hashlib.sha256(quarantine.read_bytes()).hexdigest()}
def main():
    archive=sys.argv[1];spec=CFG[archive];out=Path("out_bdc");out.mkdir(exist_ok=True)
    report={"archive":archive,"source_url":spec["url"],"expected_archive_sha":spec["sha"],"tables":{},"errors":{}}
    with tempfile.TemporaryDirectory() as td:
        p=Path(td)/"source.zip";sha=bulk.get(spec["url"],p);report["archive_sha"]=sha
        if sha!=spec["sha"]:raise RuntimeError("Official archive changed; do not mix revisions")
        with zipfile.ZipFile(p) as z:
            for tab in spec["tables"]:
                try:
                    members=[n for n in z.namelist() if PurePosixPath(n).stem.upper()==tab and PurePosixPath(n).suffix.lower() in (".tsv",".txt")]
                    if len(members)!=1:raise ValueError("Expected exactly one table")
                    dest=out/(archive+"."+tab+".parquet");quar=out/(archive+"."+tab+".quarantine.parquet")
                    report["tables"][tab]=parse_table(z,members[0],dest,quar)
                except Exception as e:
                    report["errors"][tab]=type(e).__name__+": "+str(e)[:200]
                    for name in [archive+"."+tab+".parquet",archive+"."+tab+".quarantine.parquet"]:(out/name).unlink(missing_ok=True)
    (out/"manifest.json").write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps({k:{"valid":v["valid"],"quarantined":v["quarantined"]} for k,v in report["tables"].items()}),flush=True)
    if report["errors"]:raise SystemExit(2)
if __name__=="__main__":main()
