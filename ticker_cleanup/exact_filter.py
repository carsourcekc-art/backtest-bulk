#!/usr/bin/env python3
"""Split a CSV / gzip CSV / Parquet file without editing any retained or excluded row."""
import argparse
import collections
import csv
import datetime as dt
import gzip
import hashlib
import itertools
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile

csv.field_size_limit(100_000_000)
REQUIRED = ("ticker","trade_date","security_id","decision","reason","evidence_source","evidence_asof","evidence_id")
SAVED = ("exclude_confirmed", "separate_residual")
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

def day(s):
    if isinstance(s, dt.datetime): return s.date().isoformat()
    if isinstance(s, dt.date): return s.isoformat()
    if isinstance(s,str) and DATE.fullmatch(s):
        try: return dt.date.fromisoformat(s).isoformat()
        except ValueError: pass
    return None

def fingerprint(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for b in iter(lambda:f.read(2**20), b""): h.update(b)
    return {"bytes":Path(path).stat().st_size,"sha256":h.hexdigest()}

def compile_decisions(inp,out):
    seen=0
    with sqlite3.connect(out) as conn, open(inp,encoding="utf-8-sig",newline="") as f:
        conn.execute("""create table evidence(ticker text not null,day text not null, security text not null,
                     decision text not null, reason text not null, source text not null, asof text not null, ref text not null,
                     primary key(ticker,day,security)) without rowid""")
        r=csv.DictReader(f)
        if not r.fieldnames or any(name not in r.fieldnames for name in REQUIRED): raise ValueError("Missing evidence columns")
        for row in r:
            ticker, date, sid, decision, reason, source, asof, ref=(row[k] for k in REQUIRED)
            if decision not in SAVED:
                if decision in ("retain","retain_ambiguous","keep",""): continue
                raise ValueError("Unexpected eligibility decision")
            if not ticker or not day(date) or not day(asof) or not reason or not source or not ref: raise ValueError("Evidence incomplete")
            if ticker.strip().upper() in {"QQQ","^GSPC","^IXIC","^DJI","^VIX","^RUT"}: raise ValueError("Protected reference")
            conn.execute("insert into evidence values (?,?,?,?,?,?,?,?)",(ticker.strip().upper(),date,sid,decision,reason,source,asof,ref))
            seen+=1
        # An unqualified decision plus a qualified decision at the same symbol/date is ambiguous.
        conflicts=conn.execute("""select count(*) from evidence a where security='' and exists
             (select 1 from evidence b where a.ticker=b.ticker and a.day=b.day and b.security<>'')""").fetchone()[0]
        if conflicts: raise ValueError("Overlapping qualified and whole-key decisions")
    return seen

class Map:
    def __init__(self,p,index=None):
        self.recovery=gzip.open(index,"xt",encoding="utf8",newline="") if index else None
        self.out=csv.writer(self.recovery) if self.recovery else None
        if self.out:
            self.out.writerow(("input_row_ordinal","ticker","trade_date","security_id","decision","reason","evidence_source","evidence_asof","evidence_id"))
        self.pos=-1
        self.db=sqlite3.connect(Path(p).resolve().as_uri()+"?mode=ro",uri=True)
        self.counts=collections.Counter()
        self.reasons=collections.Counter()
    def close(self):
        self.db.close()
        if self.recovery:self.recovery.close()
    def get(self,t,d,s=""):
        self.pos+=1
        d=day(d)
        if not t or not d: return 0
        v=self.db.execute("select decision,reason,source,asof,ref from evidence where ticker=? and day=? and security in ('',?)",
                          (str(t).strip().upper(),d,str(s) if s is not None else "")).fetchone()
        if not v: return 0
        self.counts[v[0]]+=1
        self.reasons[v[1]]+=1
        if self.out:self.out.writerow((self.pos,t,d,s,*v))
        return 1 if v[0]=="exclude_confirmed" else 2

def bopen(path, mode, kind=None):
    return (gzip.open if (kind or str(path)).lower().endswith(".gz") else open)(path, mode)

class CsvInput:
    def __init__(self,path,kind,encoding="utf-8"):
        import io
        self.f=io.TextIOWrapper(bopen(path,"rb",kind),encoding=encoding,newline="")
        self.encoding=encoding
        self.lines=[]
        self.parser=csv.reader(self.next_line(),strict=True)
    def next_line(self):
        for l in self.f:
            self.lines.append(l)
            yield l
    def read(self):
        values=next(self.parser)
        raw="".join(self.lines).encode(self.encoding)
        self.lines.clear()
        return values,raw
    def close(self): self.f.close()

def positions(names,t,d,s):
    names=[x.lstrip("\ufeff") for x in names]
    def find(x):
        if names.count(x)!=1: raise ValueError("Input identity key missing or duplicated")
        return names.index(x)
    return find(t),find(d),find(s) if s else None

class Ledger:
    def __init__(self):
        self.rows=collections.Counter()
        self.daily=collections.Counter()
        self.pop=[collections.Counter(),collections.Counter(),collections.Counter()]
    def csv_add(self,class_,key,values):
        self.rows[class_]+=1
        self.daily[(str(key[1]),class_)]+=1
        self.pop[class_].update(i for i,v in enumerate(values) if v!="")
    def result(self,names):
        return {"input_rows":sum(self.rows.values()),"kept_rows":self.rows[0],
                "excluded_rows":self.rows[1],"residual_rows":self.rows[2],
                "dates":{d:{"kept":self.daily[d,0],"excluded":self.daily[d,1],"residual":self.daily[d,2]}
                         for d in sorted({k[0] for k in self.daily})},
                "coverage":[{"index":i,"field":c,"source_populated":sum(p[i] for p in self.pop),
                             "kept_populated":self.pop[0][i],"removed_populated":self.pop[1][i]+self.pop[2][i]} for i,c in enumerate(names)]}

def csv_split(a,m):
    enc=a.encoding
    src=CsvInput(a.input,a.input,enc)
    hdr, rawhead=src.read()
    t,d,s=positions(hdr,a.ticker_col,a.date_col,a.identity_col)
    l=Ledger()
    with bopen(a.keep,"wb",a.input) as keep,bopen(a.removed,"wb",a.input) as gone,gzip.open(a.mask,"wb") as mask:
        keep.write(rawhead); gone.write(rawhead)
        parts=bytearray()
        while True:
            try: values,raw=src.read()
            except StopIteration: break
            if len(values)!=len(hdr): raise ValueError("CSV width mismatch; source untouched")
            key=(values[t],values[d],values[s] if s is not None else "")
            v=m.get(*key)
            (gone if v else keep).write(raw)
            parts.append(v)
            if len(parts)>=32768: mask.write(parts);parts.clear()
            l.csv_add(v,key,values)
        mask.write(parts)
    src.close()
    return l.result(hdr)

def mask_bytes(path):
    with gzip.open(path,"rb") as f:
        for b in iter(lambda:f.read(65536),b""):
            yield from b

def csv_check(a,restore=None):
    enc=a.encoding
    sources=[CsvInput(p,a.input,enc) for p in (a.keep,a.removed)]
    head=sources[0].read()[1]
    if sources[1].read()[1]!=head: raise ValueError("Backup header mismatch")
    base=None if restore else CsvInput(a.input,a.input,enc)
    out=bopen(restore,"wb",a.input) if restore else None
    try:
        if out: out.write(head)
        elif base.read()[1]!=head: raise ValueError("Source header altered")
        for v in mask_bytes(a.mask):
            if v not in (0,1,2): raise ValueError("Invalid mask")
            raw=sources[bool(v)].read()[1]
            if out: out.write(raw)
            elif base.read()[1]!=raw: raise ValueError("CSV record changed")
        for src in [*sources,*([base] if base else [])]:
            try: src.read()
            except StopIteration: continue
            raise ValueError("Unexpected record after mask")
    finally:
        for src in [*sources,*([base] if base else [])]: src.close()
        if out: out.close()

def arr_equal(pa,x,y):
    if not x.type.equals(y.type) or len(x)!=len(y): return False
    if x.equals(y): return True
    if pa.types.is_dictionary(x.type): return arr_equal(pa,x.dictionary_decode(),y.dictionary_decode())
    # Arrays may contain NaNs, which compare unequal in Arrow even on an exact round trip.
    # IPC comparison normalizes validity offsets and covers float payloads and nested arrays.
    if len(x)==0: return True
    def dump(z):
        sink=pa.BufferOutputStream()
        b=pa.record_batch([z],names=["x"])
        with pa.ipc.new_stream(sink,b.schema) as writer: writer.write_batch(b)
        return sink.getvalue()
    return dump(x).equals(dump(y))

def row_masks(a,pf):
    import pyarrow.compute as pc
    import pyarrow as pa
    m=Map(a.decisions,a.recovery_index)
    t,d,s=positions(pf.schema_arrow.names,a.ticker_col,a.date_col,a.identity_col)
    l=Ledger()
    for b in pf.iter_batches(batch_size=2048):
        tt=b.column(t).to_pylist();dd=b.column(d).to_pylist();ss=b.column(s).to_pylist() if s is not None else itertools.repeat("")
        v=bytes(m.get(*k) for k in zip(tt,dd,ss))
        for c,d_ in zip(v,dd): l.rows[c]+=1;l.daily[(str(d_),c)]+=1
        keep=pa.array([x==0 for x in v],type=pa.bool_())
        for i,c in enumerate(b.columns):
            retained=pc.sum(pc.and_(c.is_valid(),keep)).as_py() or 0
            l.pop[0][i]+=retained
            l.pop[1][i]+=len(c)-c.null_count-retained
        yield b,v
    a.stats=l.result(pf.schema_arrow.names)
    a.reasons=dict(m.reasons)
    m.close()

def parquet_split(a):
    import pyarrow as pa
    import pyarrow.parquet as pq
    src=pq.ParquetFile(a.input)
    kw={"compression":"zstd","store_schema":True,"use_compliant_nested_type":False}
    with pq.ParquetWriter(a.keep,src.schema_arrow,**kw) as keep,pq.ParquetWriter(a.removed,src.schema_arrow,**kw) as gone,gzip.open(a.mask,"wb") as mask:
        for b,v in row_masks(a,src):
            flags=pa.array([bool(x) for x in v],type=pa.bool_())
            good=b.filter([not x for x in flags.to_pylist()])
            bad=b.filter(flags)
            if good.num_rows: keep.write_batch(good,row_group_size=2048)
            if bad.num_rows: gone.write_batch(bad,row_group_size=2048)
            mask.write(v)
    return a.stats

class ArrowReader:
    def __init__(self,pf):
        self.it=iter(pf.iter_batches(batch_size=2048)); self.batch=None; self.off=0; self.pf=pf
    def read(self,n):
        import pyarrow as pa
        out=[]
        while n:
            if self.batch is None or self.off==self.batch.num_rows:
                self.batch=next(self.it); self.off=0
            k=min(n,self.batch.num_rows-self.off)
            out.append(self.batch.slice(self.off,k));self.off+=k;n-=k
        if not out: return pa.RecordBatch.from_arrays([pa.array([],type=f.type) for f in self.pf.schema_arrow],schema=self.pf.schema_arrow)
        if len(out)==1: return out[0]
        return pa.Table.from_batches(out).combine_chunks().to_batches()[0]
    def finished(self):
        if self.batch is not None and self.off!=self.batch.num_rows: return False
        return next(self.it,None) is None

def parquet_check(a,restore=None):
    import pyarrow as pa
    import pyarrow.parquet as pq
    readers=[ArrowReader(pq.ParquetFile(x)) for x in (a.keep,a.removed)]
    sch=readers[0].pf.schema_arrow
    src=None if restore else pq.ParquetFile(a.input)
    for schema in [readers[1].pf.schema_arrow,*([src.schema_arrow] if src else [])]:
        if not sch.equals(schema,check_metadata=True): raise ValueError("Parquet logical schema/metadata changed")
    ledger=mask_bytes(a.mask)
    if restore:
        with pq.ParquetWriter(restore,sch,compression="zstd",use_compliant_nested_type=False) as out:
            while v:=list(itertools.islice(ledger,2048)):
                if any(x not in (0,1,2) for x in v): raise ValueError("Invalid mask")
                good=readers[0].read(v.count(0));bad=readers[1].read(len(v)-v.count(0))
                j=k=0; order=[]
                for flag in v:
                    if flag: order.append(good.num_rows+k);k+=1
                    else: order.append(j);j+=1
                merged=pa.Table.from_batches([good,bad],schema=sch).take(order)
                out.write_table(merged)
    else:
        for b in src.iter_batches(batch_size=2048):
            v=list(itertools.islice(ledger,b.num_rows))
            if len(v)!=b.num_rows or any(x not in (0,1,2) for x in v): raise ValueError("Invalid partition mask")
            for k in (0,1):
                selected=b.filter([bool(x)==bool(k) for x in v]); n=selected.num_rows
                if not n: continue
                actual=readers[k].read(n)
                if not all(arr_equal(pa,x,y) for x,y in zip(selected.columns,actual.columns)):
                    raise ValueError("Parquet column or row values differ from input")
        if next(ledger,None) is not None: raise ValueError("Mask has extra records")
    if not all(r.finished() for r in readers): raise ValueError("Partition file has extra records")

def main():
    ap=argparse.ArgumentParser(); sub=ap.add_subparsers(dest="cmd",required=True)
    b=sub.add_parser("compile"); b.add_argument("--evidence",required=True);b.add_argument("--decisions",required=True)
    for cmd in ("split","verify","restore"):
        s=sub.add_parser(cmd)
        for name in ("input","keep","removed","mask"): s.add_argument("--"+name,required=True)
        s.add_argument("--encoding",choices=["utf-8","latin-1"],default="utf-8")
        if cmd=="split":
            for name in ("receipt","decisions","ticker-col","date-col"):s.add_argument("--"+name,required=True)
            s.add_argument("--identity-col")
            s.add_argument("--recovery-index")
        if cmd=="restore": s.add_argument("--output",required=True)
    a=ap.parse_args()
    if a.cmd=="compile":
        dest=Path(a.decisions)
        dest.parent.mkdir(parents=True,exist_ok=True)
        if dest.exists(): raise FileExistsError(dest)
        with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
            stage=Path(temp)/"map.sqlite"
            n=compile_decisions(a.evidence,stage)
            os.link(stage,dest)
        print(json.dumps({"decisions":n}))
        return
    parq=a.input.lower().endswith(".parquet")
    if not parq and not a.input.lower().endswith((".csv",".csv.gz")):raise ValueError("Unsupported format")
    check=parquet_check if parq else csv_check
    if a.cmd=="verify": check(a);return
    if a.cmd=="restore":
        if Path(a.output).exists(): raise FileExistsError(a.output)
        check(a,a.output)
        return
    if any(Path(p).exists() for p in [a.keep,a.removed,a.mask,a.receipt,a.recovery_index] if p): raise FileExistsError("Use fresh staging paths")
    before=fingerprint(a.input)
    if parq:
        result=parquet_split(a); reasons=a.reasons
    else:
        m=Map(a.decisions,a.recovery_index)
        try: result=csv_split(a,m); reasons=dict(m.reasons)
        finally: m.close()
    check(a)
    if a.recovery_index:
        with gzip.open(a.recovery_index,"rt",encoding="utf8",newline="") as f:
            rows=csv.DictReader(f)
            for expected,r in itertools.zip_longest((i for i,flag in enumerate(mask_bytes(a.mask)) if flag),rows):
                if expected is None or r is None or expected!=int(r["input_row_ordinal"]):
                    raise ValueError("Backup index does not match partition mask")
        result["recovery_index"]=fingerprint(a.recovery_index)
    if before!=fingerprint(a.input): raise ValueError("Input changed during validation")
    result.update({"source":before,"keep":fingerprint(a.keep),"removed":fingerprint(a.removed),"mask":fingerprint(a.mask),
                   "decision_map":fingerprint(a.decisions),"reasons":reasons,"status":"validated"})
    temp=Path(a.receipt+".tmp");temp.write_text(json.dumps(result,ensure_ascii=False,separators=(",",":")))
    os.replace(temp,a.receipt)

if __name__=="__main__":main()
