"""SEC initial Schedule 13G issuer/event metadata; never retain filing body or filer identity."""
import csv, hashlib, html, io, json, os, re, sys, time, urllib.request, urllib.error, zipfile
from collections import Counter, defaultdict
from datetime import datetime, date
from pathlib import Path

ROOT="https://www.sec.gov/Archives/"
UA=os.environ["SEC_USER_AGENT"]
LOW,HIGH="2024-10-01","2026-05-31"
YEAR=int(sys.argv[1][:4]); Q=int(sys.argv[1][5:]); OUT=Path(sys.argv[2])
if (YEAR,Q) not in ((2024,4),(2025,1),(2025,2),(2025,3),(2025,4),(2026,1),(2026,2)): raise SystemExit("unsupported quarter")
OUT.mkdir(parents=True,exist_ok=True)
FORMS={"SC 13G":"13G","SCHEDULE 13G":"13G"}

def get(rel, cap):
    if not re.fullmatch(r"edgar/(full-index/\d{4}/QTR[1-4]/master.zip|data/\d{1,10}/\d{18}/\d{10}-\d{2}-\d{6}-index-headers.html)",rel):
        raise ValueError("unexpected SEC path")
    for attempt in range(2):
        time.sleep(1.06 if attempt==0 else 3*(2**attempt))
        try:
            req=urllib.request.Request(ROOT+rel,headers={"User-Agent":UA,"Accept-Encoding":"identity","Connection":"close"})
            with urllib.request.urlopen(req,timeout=18) as r:
                if r.geturl()!=ROOT+rel: raise ValueError("redirect refused")
                data=r.read(cap+1)
            if len(data)>cap: raise ValueError("response too large")
            return data
        except urllib.error.HTTPError as e:
            if e.code in (403,404) or attempt==1: raise
        except (TimeoutError, urllib.error.URLError):
            if attempt==1: raise

def one(body, acc, form, filed):
    s=body.decode("utf-8","replace").replace("\r","")
    block=re.search(r"(?is)&lt;SEC-HEADER&gt;(.*?)&lt;/SEC-HEADER&gt;",s)
    if block:s=block.group(1)
    else:
        block=re.search(r"(?is)<SEC-HEADER>(.*?)</SEC-HEADER>",s)
        if block:s=block.group(1)
    s=re.sub(r"(?i)<ACCEPTANCE-DATETIME>", "ACCEPTANCE-DATETIME: ",s)
    s=re.sub(r"(?i)</SEC-HEADER>", "\nSTOP-SEC-HEADER\n",s)
    s=re.sub(r"<[^>]+>","",s)
    s=html.unescape(s).replace("\xa0"," ")
    s=re.sub(r"(?i)<ACCEPTANCE-DATETIME>", "ACCEPTANCE-DATETIME: ",s)
    s=re.split(r"(?i)</SEC-HEADER>|STOP-SEC-HEADER",s,maxsplit=1)[0]
    found=re.search(r"(?m)^[ \t]*ACCESSION NUMBER:[ \t]*(\d{10}-\d{2}-\d{6})[ \t]*$",s)
    ty=re.search(r"(?m)^[ \t]*CONFORMED SUBMISSION TYPE:[ \t]*([^\n]+)",s)
    when=re.search(r"(?m)^[ \t]*FILED AS OF DATE:[ \t]*(\d{8})[ \t]*$",s)
    ts=re.search(r"(?m)^[ \t]*ACCEPTANCE-DATETIME:[ \t]*(\d{14})",s)
    ciks=set()
    subject=False
    for raw_line in s.splitlines():
        line=raw_line.strip()
        if line=="SUBJECT COMPANY:":subject=True;continue
        if line in ("FILED BY:","REPORTING OWNER:","ISSUER:"):
            subject=False;continue
        if subject:
            m=re.fullmatch(r"CENTRAL INDEX KEY:[ \t]*(\d{1,10})",line)
            if m:ciks.add(m.group(1))
    if not found or found.group(1)!=acc or not ty or FORMS.get(ty.group(1).strip())!=form or not when or not ts or len(ciks)!=1:
        if acc=="0000897101-24-000489":print("SEC sample checks",bool(found),bool(ty),bool(when),bool(ts),len(ciks),flush=True)
        return None
    fd=datetime.strptime(when.group(1),"%Y%m%d").date().isoformat()
    if fd!=filed:return None
    stamp=datetime.strptime(ts.group(1),"%Y%m%d%H%M%S").isoformat()
    if stamp[:10]>fd or int(next(iter(ciks)))<=0:return None
    return (int(next(iter(ciks))),fd,stamp,acc,form, int(form.endswith("/A")))

# Official filing sample independently checked using SEC displayed metadata.
smp=get("edgar/data/1849380/000089710124000489/0000897101-24-000489-index-headers.html",4_000_000)
assert one(smp,"0000897101-24-000489","13G","2024-10-01")== (1849380,"2024-10-01","2024-10-01T17:01:18","0000897101-24-000489","13G",0),"SEC header self-test failed"
targets=defaultdict(set); quarters=[]
for q in (Q,):
    rel=f"edgar/full-index/{YEAR}/QTR{q}/master.zip"
    raw=get(rel,64_000_000); count=0
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        matches=[n for n in z.namelist() if n.lower()=="master.idx"]; assert len(matches)==1
        with z.open(matches[0]) as src:
            for line in src:
                cols=line.decode("latin-1").strip().split("|")
                if len(cols)!=5: continue
                _,_,form,dt,p=cols;f=FORMS.get(form)
                if not f or not re.fullmatch(r"\d{4}-\d{2}-\d{2}",dt) or not LOW<=dt<=HIGH:continue
                m=re.fullmatch(r"edgar/data/(\d{1,10})/(\d{10}-\d{2}-\d{6})\.txt",p)
                if not m: continue
                cik,acc=m.groups()
                targets[(dt,acc,f)].add(cik);count+=1
    quarters.append({"quarter":q,"sha256":hashlib.sha256(raw).hexdigest(),"candidate_index_rows":count})
    print(f"Quarter {q}: {count} candidate rows",flush=True)
assert 0<len(targets)<=7000,"initial 13G quarter volume exceeds bounded runner scope"
valid=[];reason=Counter();accessions=set();unresolved=[];net_streak=0;processed=0
p=OUT/"beneficial_ownership_initial_13g.csv"
p.open("w").close()
header=["subject_issuer_cik","sec_filed_date","sec_accepted_at_eastern","accession","schedule","is_amendment"]
def checkpoint():
    failed_count=len(targets)-len(valid)
    status="PASS" if processed==len(targets) and not unresolved else "PARTIAL_AUDIT"
    if status=="PASS" and not valid:status="PARTIAL_AUDIT"
    with (OUT/"unresolved_accessions.csv").open("w",newline="") as o:
        w=csv.writer(o);w.writerow(["filed_date","accession","schedule","unresolved_reason"]);w.writerows(unresolved)
    meta={"status":status,"year":YEAR,"method":"SEC master indexes plus exact SEC subject CIK; filing acceptance is not a guarantee of exact public timestamp; use next session or later; no holdings amount or percentage inferred","coverage":{"published_subject_rows":len(valid),"scheduled_candidates":len(targets),"processed_candidates":processed,"remaining_unattempted":len(targets)-processed,"excluded":dict(reason)},"source_quarters":quarters,"sha256":hashlib.sha256(p.read_bytes()).hexdigest(),"unresolved_sha256":hashlib.sha256((OUT/"unresolved_accessions.csv").read_bytes()).hexdigest()}
    tmp=OUT/"receipt.tmp"
    tmp.write_text(json.dumps(meta,indent=2)+"\n")
    tmp.replace(OUT/"receipt.json")

with p.open("w",newline="") as out:
    w=csv.writer(out);w.writerow(header);out.flush();checkpoint()
    for k,((dt,acc,f),candidates) in enumerate(sorted(targets.items()),1):
        processed=k
        if acc in accessions:
            reason["duplicate_accession"]+=1
            unresolved.append([dt,acc,f,"duplicate_accession"])
            continue
        accessions.add(acc)
        if len(candidates)>8:
            reason["ambiguous_archive_path"]+=1
            unresolved.append([dt,acc,f,"ambiguous_archive_path"])
            continue
        output=None; transient=False; limited=False
        for c in sorted(candidates):
            rel=f"edgar/data/{c}/{acc.replace('-','')}/{acc}-index-headers.html"
            try:
                output=one(get(rel,4_000_000),acc,f,dt)
                if output:break
            except urllib.error.HTTPError as e:
                reason[f"header_attempt_http_{e.code}"]+=1
                if e.code in (403,429):
                    limited=True;break
                if e.code not in (404,410):transient=True
            except (TimeoutError,urllib.error.URLError):
                transient=True;reason["header_attempt_timeout"]+=1
            except ValueError:
                reason["header_attempt_malformed"]+=1
        if output:
            valid.append(output);w.writerow(output);net_streak=0
        else:
            kind="security_or_rate_limit" if limited else "transient_network" if transient else "unverified_subject"
            reason[kind]+=1;unresolved.append([dt,acc,f,kind])
            net_streak=net_streak+1 if transient or limited else 0
        if k%100==0:
            out.flush();checkpoint()
            print(f"Checked {k}/{len(targets)} filings; {len(valid)} exact subjects",flush=True)
        if net_streak>=12:
            print("Stopped after repeated source errors; preserving partial audited output",flush=True);break
    out.flush();checkpoint()
assert len({r[3] for r in valid})==len(valid) and len(valid)+len(unresolved)==processed
print(f"Finished checked={processed}/{len(targets)}, exact_subjects={len(valid)}, unresolved={len(unresolved)}",flush=True)
