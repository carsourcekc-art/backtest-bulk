"""Rebuild CSV directly from authoritative Parquet, with typed round-trip validation.
No research, field selection, joins, or source mutations. Private Drive staging only.
"""
import argparse, csv, hashlib, json, os, pathlib, re, tempfile
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as acsv
import pyarrow.parquet as pq

FIELDS = 104
SETS = ("all", "A", "B", "C", "D")
SHARDS = 40
NAME = re.compile(r"^(20\d\d_\d\d)_(Nano_Mid|Large_Mega|Unresolved)(?:_([ABCD]))?\.parquet$")
FOLDER = "application/vnd.google-apps.folder"
META = "id,name,size,md5Checksum,version,appProperties,mimeType,parents,trashed"

def digest(p):
    h=hashlib.md5()
    with open(p,"rb") as f:
        for b in iter(lambda:f.read(8*1024*1024),b""): h.update(b)
    return h.hexdigest()

def equal(a,b):
    if a.type != b.type or len(a)!=len(b): return False
    if not pc.all(pc.equal(pc.is_null(a),pc.is_null(b))).as_py(): return False
    if pa.types.is_floating(a.type):
        same=pc.or_(pc.equal(a,b),pc.and_(pc.is_nan(a),pc.is_nan(b)))
        # Preserve signs of zero, where CSV round-trip supports them.
        u=pa.uint64() if a.type==pa.float64() else pa.uint32() if a.type==pa.float32() else pa.uint16()
        z=pc.and_(pc.equal(a,0),pc.equal(b,0))
        same=pc.if_else(z,pc.equal(a.combine_chunks().view(u),b.combine_chunks().view(u)),same)
        return pc.all(pc.fill_null(same,True)).as_py() is not False
    return a.equals(b)

def convert(src,dst,expected=FIELDS):
    t=pq.read_table(src)
    if len(t.column_names)!=expected or len(set(t.column_names))!=expected:
        raise ValueError("unexpected column count or duplicate column names")
    # No silently flattened/omitted fields. Unsupported data types fail safely.
    acsv.write_csv(t,dst,write_options=acsv.WriteOptions(quoting_style="needed",batch_size=8192))
    with open(dst,encoding="utf-8",newline="") as f:
        if next(csv.reader(f))!=t.column_names: raise ValueError("header mismatch")
    r=acsv.read_csv(dst,read_options=acsv.ReadOptions(block_size=32*1024*1024),
        parse_options=acsv.ParseOptions(newlines_in_values=True),
        convert_options=acsv.ConvertOptions(column_types=t.schema,strings_can_be_null=True,
            quoted_strings_can_be_null=False,null_values=[""],check_utf8=True))
    if r.num_rows!=t.num_rows or r.column_names!=t.column_names: raise ValueError("row/header mismatch")
    for a,b in zip(t.columns,r.columns):
        if not equal(a,b): raise ValueError("typed column round-trip mismatch")
    return {"rows":t.num_rows,"cols":len(t.column_names),
        "schema":hashlib.sha256(json.dumps(t.column_names,separators=(",",":")).encode()).hexdigest(),
        "md5":digest(dst)}

def connect():
    from googleapiclient.discovery import build
    from google.oauth2.credentials import Credentials
    from google.oauth2.service_account import Credentials as ServiceCredentials
    raw=os.environ.get("BACKTEST_DRIVE_CREDENTIALS","")
    conf=os.environ.get("BACKTEST_PARITY_CONFIG","")
    if not raw or not conf: raise RuntimeError("Missing BACKTEST_DRIVE_CREDENTIALS or BACKTEST_PARITY_CONFIG repository secret")
    info=json.loads(raw); config=json.loads(conf)
    scopes=["https://www.googleapis.com/auth/drive"]
    credentials=(ServiceCredentials.from_service_account_info(info,scopes=scopes)
                 if info.get("type")=="service_account" else Credentials.from_authorized_user_info(info,scopes))
    assert set(config["sources"])==set(SETS)
    return build("drive","v3",credentials=credentials,cache_discovery=False),config

def list_items(d,folder):
    result=[]; token=None
    while True:
        x=d.files().list(q=f"'{folder}' in parents and trashed=false",fields=f"nextPageToken,files({META})",
          pageSize=1000,pageToken=token,supportsAllDrives=True,includeItemsFromAllDrives=True).execute(num_retries=5)
        result.extend(x["files"]); token=x.get("nextPageToken")
        if not token:return result

def get(d,id):
    return d.files().get(fileId=id,fields=META,supportsAllDrives=True).execute(num_retries=5)

def folder(d,parent,name,create=False):
    found=[x for x in list_items(d,parent) if x["name"]==name and x["mimeType"]==FOLDER]
    if len(found)>1: raise ValueError("duplicate staging folders")
    if found:return found[0]["id"]
    if not create: raise ValueError("staging folder missing")
    return d.files().create(body={"name":name,"mimeType":FOLDER,"parents":[parent]},fields="id",
       supportsAllDrives=True).execute(num_retries=5)["id"]

def inventory(d,c):
    inv={}; logical={}
    for lane in SETS:
        fs=[x for x in list_items(d,c["sources"][lane]) if x["name"].endswith(".parquet")]
        keys=[]
        for x in fs:
            m=NAME.fullmatch(x["name"])
            if not m or (m.group(3) and m.group(3)!=lane) or not x.get("md5Checksum"):
                raise ValueError("unexpected source partition or missing checksum")
            keys.append((m.group(1),m.group(2)))
        if len(fs)!=219 or len(set(keys))!=219: raise ValueError("source must contain 219 distinct partitions")
        expected={(f"{y:04d}_{m:02d}",k) for y in range(2020,2027) for m in range(1,13) 
                  if (y,m)>=(2020,5) and (y,m)<=(2026,5) for k in ("Nano_Mid","Large_Mega","Unresolved")}
        if set(keys)!=expected: raise ValueError("monthly coverage mismatch")
        inv[lane]=sorted(fs,key=lambda x:x["name"]);logical[lane]=keys
    return inv

def download(d,item,p):
    from googleapiclient.http import MediaIoBaseDownload
    with open(p,"wb") as f:
        dl=MediaIoBaseDownload(f,d.files().get_media(fileId=item["id"],supportsAllDrives=True),chunksize=16*1024*1024)
        done=False
        while not done: _,done=dl.next_chunk(num_retries=5)
    if digest(p)!=item["md5Checksum"]: raise ValueError("source download checksum mismatch")

def upload(d,p,body):
    from googleapiclient.http import MediaFileUpload
    media=MediaFileUpload(str(p),mimetype="application/octet-stream",resumable=True,chunksize=16*1024*1024)
    return d.files().create(body=body,media_body=media,fields=META,supportsAllDrives=True).execute(num_retries=5)

def valid(d,x,s):
    a=x.get("appProperties",{})
    return (a.get("verified")=="csv104-v1" and a.get("source_id")==s["id"] and
       a.get("source_md5")==s["md5Checksum"] and a.get("source_version")==s.get("version")
       and a.get("output_md5")==x.get("md5Checksum") and a.get("cols")==str(FIELDS)
       and a.get("rows","").isdigit() and bool(a.get("schema")))

def root(d,c,create=False):
    return folder(d,c["output_parent"],c.get("output_name","CSV104 Verified Parity"),create)

def preflight(d,c):
    inv=inventory(d,c); dest=root(d,c,True)
    for lane in SETS: folder(d,dest,lane,True)
    # Read actual source data and perform a full typed conversion + temporary private write.
    source=min(inv["all"],key=lambda x:int(x["size"]))
    with tempfile.TemporaryDirectory() as tmp:
        p=pathlib.Path(tmp)/"input.parquet"; q=pathlib.Path(tmp)/"output.csv"
        download(d,source,p); result=convert(p,q)
        x=upload(d,q,{"name":"preflight_verified.csv","parents":[dest]})
        if x.get("md5Checksum")!=result["md5"]:raise ValueError("preflight upload checksum mismatch")
        d.files().update(fileId=x["id"],body={"trashed":True},supportsAllDrives=True).execute(num_retries=5)
    print("Preflight passed: 5 datasets, 219 partitions each, validated source and private upload.")

def worker(d,c,shard):
    inv=inventory(d,c);dest=root(d,c)
    failures=0; done=0; skipped=0
    for lane in SETS:
        out=folder(d,dest,lane)
        existing={}
        for x in list_items(d,out):existing.setdefault(x["name"],[]).append(x)
        for s in inv[lane]:
            if int(hashlib.sha256((lane+"/"+s["name"]).encode()).hexdigest(),16)%SHARDS!=shard: continue
            name=s["name"].removesuffix(".parquet")+".csv"
            try:
                matches=existing.get(name,[])
                if len(matches)>1: raise ValueError("duplicate existing destination")
                if matches:
                    if valid(d,matches[0],s): skipped+=1; continue
                    raise ValueError("existing output conflicts; preserve it and investigate")
                with tempfile.TemporaryDirectory() as tmp:
                    p=pathlib.Path(tmp)/"in.parquet"; q=pathlib.Path(tmp)/"out.csv"
                    download(d,s,p); v=convert(p,q)
                    current=get(d,s["id"])
                    if current.get("version")!=s.get("version") or current.get("md5Checksum")!=s["md5Checksum"]:
                        raise ValueError("source changed")
                    props={"verified":"csv104-v1","source_id":s["id"],"source_md5":s["md5Checksum"],
                        "source_version":s["version"],"output_md5":v["md5"],"cols":str(v["cols"]),
                        "rows":str(v["rows"]),"schema":v["schema"]}
                    x=upload(d,q,{"name":name,"parents":[out],"appProperties":props})
                    if not valid(d,get(d,x["id"]),s):raise ValueError("upload metadata mismatch")
                    done+=1
            except Exception as e:
                # Never print private names, IDs, cell values, source URLs or API errors publicly.
                failures+=1; print("Partition failed:",type(e).__name__)
    print(f"Shard {shard}: verified={done} existing_verified={skipped} failed={failures}")
    if failures:raise RuntimeError("one or more partitions failed; rerun failed job only")

def verify(d,c):
    inv=inventory(d,c); dest=root(d,c); totals={}; per={}; schemas=set(); report=[]
    for lane in SETS:
        out=folder(d,dest,lane); items=list_items(d,out); by={}
        for x in items:by.setdefault(x["name"],[]).append(x)
        if len(items)!=219:raise ValueError("output count mismatch")
        per[lane]={}
        for s in inv[lane]:
            name=s["name"].removesuffix(".parquet")+".csv"; matches=by.get(name,[])
            if len(matches)!=1 or not valid(d,matches[0],s):raise ValueError("missing or unverified CSV")
            x=matches[0];a=x["appProperties"];m=NAME.fullmatch(s["name"]); key=m.group(1)+"_"+m.group(2)
            per[lane][key]=int(a["rows"]);schemas.add(a["schema"])
            report.append({"dataset":lane,"partition":key,"source":s["id"],"csv":x["id"],"rows":int(a["rows"]),
              "columns":int(a["cols"]),"source_md5":s["md5Checksum"],"csv_md5":x["md5Checksum"]})
        totals[lane]=sum(per[lane].values())
    if len(schemas)!=1:raise ValueError("source field names/order differ across partitions")
    for key,n in per["all"].items():
        if n!=sum(per[lane][key] for lane in SETS[1:]):raise ValueError("ABCD row count mismatch")
    with tempfile.TemporaryDirectory() as tmp:
        p=pathlib.Path(tmp)/"report.json";p.write_text(json.dumps({"status":"VERIFIED","fields":FIELDS,
          "totals":totals,"files":report},indent=2)); uploaded=upload(d,p,{"name":"Verification_Report.json","parents":[dest]})
        if uploaded.get("md5Checksum")!=digest(p):raise ValueError("report checksum mismatch")
    print("Verified all 1,095 CSVs; 104 columns, typed values, source versions, output checksums and ABCD counts.")

if __name__=="__main__":
    parser=argparse.ArgumentParser(); parser.add_argument("mode",choices=["local","preflight","worker","verify"])
    parser.add_argument("--input");parser.add_argument("--output");parser.add_argument("--shard",type=int)
    parser.add_argument("--expected-fields",type=int,default=FIELDS);a=parser.parse_args()
    if a.mode=="local": print(json.dumps(convert(a.input,a.output,a.expected_fields)));raise SystemExit(0)
    try:
        d,c=connect()
        if a.mode=="preflight":preflight(d,c)
        elif a.mode=="verify":verify(d,c)
        else:
            if a.shard is None or not 0<=a.shard<SHARDS:raise ValueError("invalid shard")
            worker(d,c,a.shard)
    except Exception as e:
        # Only the missing-secret message is safe to display in public Actions logs.
        print(str(e) if str(e).startswith("Missing BACKTEST_") else "Parity processing failed: "+type(e).__name__)
        raise SystemExit(1)
