"""ABCD v1: deterministic, lossless partition of one CSV or Parquet file.
Usage: python split_abcd.py INPUT OUTPUT_ROOT --key ticker
Use the same canonical identity key in every source; aliases must be mapped first.
"""
import argparse, csv, hashlib, json, pathlib, tempfile, os
from contextlib import ExitStack
GROUPS = "ABCD"
def group(value):
    if value is None or not str(value).strip():
        raise ValueError("Missing identity")
    return GROUPS[hashlib.sha256(("abcd-v1:"+str(value).strip().upper()).encode()).digest()[0] % 4]
def split(src, root, key):
    src, root = pathlib.Path(src), pathlib.Path(root)
    kind = src.suffix.lower()
    if kind not in (".csv", ".parquet"): raise ValueError("Unsupported format")
    targets = {g: root/g/src.name for g in GROUPS}
    if any(p.exists() for p in targets.values()): raise FileExistsError("Output already exists")
    root.mkdir(parents=True, exist_ok=True)
    counts = dict.fromkeys(GROUPS, 0)
    total = 0
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        paths = {g: pathlib.Path(tmp)/g for g in GROUPS}
        if kind == ".csv":
            csv.field_size_limit(20_000_000)
            with ExitStack() as stack:
                r = csv.reader(stack.enter_context(src.open(encoding="utf-8-sig", newline="")))
                header = next(r)
                i = header.index(key)
                writers = {g: csv.writer(stack.enter_context(p.open("w",encoding="utf-8",newline=""))) for g,p in paths.items()}
                for w in writers.values(): w.writerow(header)
                for row in r:
                    if len(row)!=len(header): raise ValueError("Malformed row")
                    g=group(row[i]); writers[g].writerow(row); counts[g]+=1; total+=1
            for g,p in paths.items():
                with p.open(encoding="utf-8",newline="") as f:
                    r=csv.reader(f); assert next(r)==header
                    n=0
                    for row in r:
                        assert group(row[i])==g; n+=1
                    assert n==counts[g]
        else:
            import pyarrow as pa
            import pyarrow.parquet as pq
            pf=pq.ParquetFile(src)
            with ExitStack() as stack:
                writers={g:stack.enter_context(pq.ParquetWriter(p,pf.schema_arrow)) for g,p in paths.items()}
                for batch in pf.iter_batches():
                    t=pa.Table.from_batches([batch]); labels=[group(v) for v in t[key].to_pylist()]
                    total+=len(t)
                    for g,w in writers.items():
                        part=t.filter(pa.array([v==g for v in labels],type=pa.bool_()))
                        w.write_table(part); counts[g]+=len(part)
            for g,p in paths.items():
                q=pq.ParquetFile(p); assert q.metadata.num_rows==counts[g]
                for b in q.iter_batches(columns=[key]):
                    assert all(group(v)==g for v in b.column(0).to_pylist())
            assert total==pf.metadata.num_rows
        assert sum(counts.values())==total
        for g,p in targets.items():
            p.parent.mkdir(parents=True,exist_ok=True)
            os.link(paths[g],p)
    return {"source":str(src),"rows":total,"groups":counts,"version":"abcd-v1"}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("input"); p.add_argument("output_root"); p.add_argument("--key",required=True)
    a=p.parse_args(); print(json.dumps(split(a.input,a.output_root,a.key)))
