"""Use the EXISTING backtest: rclone credential. No new folder configuration.
Find the current V33 release by its known structure; stage verified CSVs only.
"""
import argparse, json, os, pathlib, subprocess, tempfile, hashlib, re
from parquet_csv_parity import convert, digest, FIELDS, SETS, SHARDS, NAME

REMOTE="backtest:"
RELEASE="00 CURRENT V33 Validated Ticker Cleaned Backtest"
STAGE="CSV104 Verified Parity"
CONFIG=os.environ.get("RCLONE_CONFIG","")
def cli(*args):
    cmd=["rclone","--config",CONFIG,"--log-level","ERROR","--retries","5","--low-level-retries","10",*args]
    r=subprocess.run(cmd,capture_output=True,check=False)
    if r.returncode: raise RuntimeError("Private Drive operation failed: "+args[0])
    return r.stdout
def path(*parts):
    return parts[0].rstrip("/")+"/"+"/".join(parts[1:]) if not parts[0].endswith(":") else parts[0]+"/".join(parts[1:])
def listing(remote,dirs=False,recursive=False):
    args=["lsjson",remote]
    if dirs:args+=["--dirs-only"]
    else:args+=["--files-only","--hash","--hash-type","MD5"]
    if recursive:args+=["--recursive","--max-depth","6"]
    return json.loads(cli(*args))
def md5(x):return {k.lower():v for k,v in (x.get("Hashes") or {}).items()}.get("md5","").lower()
def fp(x):
    h=md5(x)
    if not h or not x.get("Size",0)>0 or not x.get("ID"):raise ValueError("missing source fingerprint")
    return {"id":x["ID"],"md5":h,"size":x["Size"],"modified":x.get("ModTime")}
def stat(remote):
    return json.loads(cli("lsjson",remote,"--stat","--hash","--hash-type","MD5"))
def get_root():
    # Handle a credential already scoped to the correct release.
    kids={x["Name"] for x in listing(REMOTE,dirs=True)}
    if {"03 Complete Monthly Lite Parquet","04 Blind ABCD Research Partitions"}<=kids:return REMOTE
    matches=[x["Path"] for x in listing(REMOTE,dirs=True,recursive=True) if x["Name"]==RELEASE]
    if len(matches)!=1:raise ValueError("current V33 release not uniquely accessible")
    return path(REMOTE,matches[0])
def source_folders(root):
    return {"all":path(root,"03 Complete Monthly Lite Parquet"),
      **{g:path(root,"04 Blind ABCD Research Partitions",g,"Monthly Screening Parquet") for g in SETS[1:]}}
def inventory(root):
    data={}
    expected={(f"{y:04d}_{m:02d}",k) for y in range(2020,2027) for m in range(1,13)
              if (y,m)>=(2020,5) and (y,m)<=(2026,5) for k in ("Nano_Mid","Large_Mega","Unresolved")}
    for lane,folder in source_folders(root).items():
        items={}
        for f in listing(folder):
            name=f["Name"]
            if not name.endswith(".parquet"):continue
            m=NAME.fullmatch(name)
            if not m or (m.group(3) and m.group(3)!=lane):raise ValueError("unexpected partition name")
            key=(m.group(1),m.group(2))
            if key in items:raise ValueError("duplicate source partition")
            items[key]={"name":name,"fingerprint":fp(f)}
        if set(items)!=expected:raise ValueError("source coverage differs from expected 219 partitions")
        data[lane]=[items[k] for k in sorted(items)]
    return data
def pull(remote,local):cli("copyto",remote,str(local))
def upload(local,remote):
    # --immutable never replaces a differently hashed item.
    cli("copyto",str(local),remote,"--checksum","--immutable")
    r=stat(remote)
    if md5(r)!=digest(local) or r["Size"]!=local.stat().st_size:raise ValueError("uploaded bytes failed checksum")
def get_json(remote):
    return json.loads(cli("cat",remote))
def put_json(obj,remote):
    with tempfile.TemporaryDirectory() as t:
        f=pathlib.Path(t)/"receipt.json"
        f.write_text(json.dumps(obj,sort_keys=True,separators=(",",":")),encoding="utf-8")
        upload(f,remote)
def output_name(s):return s["name"].removesuffix(".parquet")+".csv"
def shard_of(lane,s):return int(hashlib.sha256((lane+"/"+s["name"]).encode()).hexdigest(),16)%SHARDS
def receipt_path(dest,lane,s):return path(dest,"Receipts",lane,output_name(s)+".json")
def receipt_ok(r,s,remote_file):
    return (r.get("marker")=="csv104-rclone-v1" and r.get("source")==s["fingerprint"]
      and r.get("cols")==FIELDS and r.get("output_md5")==md5(remote_file)
      and isinstance(r.get("rows"),int) and bool(r.get("schema")))
def check_source(root,lane,s):
    remote=path(source_folders(root)[lane],s["name"])
    if fp(stat(remote))!=s["fingerprint"]:raise ValueError("source changed since inventory")
    return remote
def process(root,dest,lane,s,existing_receipts):
    src=check_source(root,lane,s)
    name=output_name(s);target=path(dest,lane,name);rp=receipt_path(dest,lane,s)
    if name+".json" in existing_receipts:
        if receipt_ok(get_json(rp),s,stat(target)):return False
        raise ValueError("existing receipt or output conflicts; unchanged")
    with tempfile.TemporaryDirectory() as t:
        p=pathlib.Path(t)/"in.parquet";q=pathlib.Path(t)/"out.csv"
        pull(src,p)
        if digest(p)!=s["fingerprint"]["md5"] or p.stat().st_size!=s["fingerprint"]["size"]:
            raise ValueError("input fingerprint mismatch")
        v=convert(p,q)
        check_source(root,lane,s)
        upload(q,target)
        put_json({"marker":"csv104-rclone-v1","source":s["fingerprint"],"output_md5":v["md5"],
                  "cols":v["cols"],"rows":v["rows"],"schema":v["schema"]},rp)
    return True
def preflight():
    root=get_root();dest=path(root,STAGE);inv=inventory(root)
    for lane in SETS:
        for d in (path(dest,lane),path(dest,"Receipts",lane)):cli("mkdir",d)
    # Persist immutable private inventory. Existing conflicting release is not overwritten.
    put_json(inv,path(dest,"source_manifest.json"))
    lane="all";s=min(inv[lane],key=lambda s:s["fingerprint"]["size"])
    existing={f["Name"] for f in listing(path(dest,"Receipts",lane))}
    process(root,dest,lane,s,existing)
    print("Preflight verified a real 104-column source conversion and private Drive write; 1095 source files.")
def worker(shard):
    root=get_root();dest=path(root,STAGE);inv=get_json(path(dest,"source_manifest.json"))
    done=skipped=failed=0
    for lane in SETS:
        existing={f["Name"] for f in listing(path(dest,"Receipts",lane))}
        for s in inv[lane]:
            if shard_of(lane,s)!=shard:continue
            try:
                if process(root,dest,lane,s,existing):done+=1
                else:skipped+=1
            except Exception as e:
                failed+=1;print("Partition requires retry:",type(e).__name__)
    print(f"Shard {shard}: verified={done}, existing_verified={skipped}, failed={failed}")
    if failed:raise RuntimeError("Retry failed shard only")
def verify():
    root=get_root();dest=path(root,STAGE);inv=get_json(path(dest,"source_manifest.json"))
    if inventory(root)!=inv:raise ValueError("authoritative source set changed")
    totals={};per={};schemas=set();report=[]
    with tempfile.TemporaryDirectory() as t:
        for lane in SETS:
            fs=listing(path(dest,lane));by={x["Name"]:x for x in fs}
            if len(fs)!=219 or len(by)!=219:raise ValueError("CSV file count mismatch")
            receipts=pathlib.Path(t)/lane
            cli("copy",path(dest,"Receipts",lane),str(receipts),"--transfers","12")
            if len(list(receipts.glob("*.json")))!=219:raise ValueError("receipt count mismatch")
            per[lane]={}
            for s in inv[lane]:
                name=output_name(s);x=by[name]
                r=json.loads((receipts/(name+".json")).read_text())
                if not receipt_ok(r,s,x):raise ValueError("unverified output")
                m=NAME.fullmatch(s["name"]);key=m.group(1)+"_"+m.group(2)
                per[lane][key]=r["rows"];schemas.add(r["schema"])
                report.append({"dataset":lane,"partition":key,"source":s["fingerprint"],
                              "csv":x.get("ID"),"csv_md5":md5(x),"rows":r["rows"],"columns":r["cols"]})
            totals[lane]=sum(per[lane].values())
    if len(schemas)!=1:raise ValueError("source field names/order differ")
    for key,n in per["all"].items():
        if n!=sum(per[g][key] for g in SETS[1:]):raise ValueError("ABCD row count mismatch")
    put_json({"status":"VERIFIED","files":report,"fields":FIELDS,"totals":totals},path(dest,"Verification_Report.json"))
    print("Verified 1095 CSVs: all typed data, 104 fields, unchanged source fingerprints, and ABCD counts.")

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("mode",choices=["preflight","worker","verify"]);p.add_argument("--shard",type=int)
    a=p.parse_args()
    try:
        if not CONFIG:raise RuntimeError("Missing existing BACKTEST_DRIVE_CONFIG")
        if a.mode=="preflight":preflight()
        elif a.mode=="verify":verify()
        else:
            if a.shard is None or not 0<=a.shard<SHARDS:raise ValueError("invalid shard")
            worker(a.shard)
    except Exception as e:
        print("Private Drive parity stopped: "+type(e).__name__)
        raise SystemExit(1)
