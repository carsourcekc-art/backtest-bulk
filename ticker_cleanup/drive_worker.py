"""Private candidate staging only; never overwrites source or current release."""
import hashlib,json,os,pathlib,re,subprocess,sys,tempfile
AUTH=os.environ['CLEANUP_PRIVATE_PREFIX'].rstrip('/')
CONFIG=os.environ['RCLONE_CONFIG']
def run(*args):
    x=subprocess.run(['rclone','--config',CONFIG,'--log-level','ERROR',*args],capture_output=True,check=False)
    if x.returncode: raise RuntimeError('Drive operation failed: '+args[0])
    return x.stdout
def dest(*parts): return '/'.join([AUTH,*parts])
def safe(s): return isinstance(s,str) and s.startswith('backtest:') and '\n' not in s and '..' not in s
def sha(p):
    with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def stat(remote):
    v=json.loads(run('lsjson','--stat','--hash','--hash-type','MD5',remote))
    return dict(ID=v['ID'],Size=v['Size'],ModTime=v.get('ModTime'),MD5=v.get('Hashes',{}).get('MD5'))
def pull(remote,path):run('copyto',remote,str(path))
def push(path,remote):
    run('copyto','--immutable',str(path),remote)
    with tempfile.TemporaryDirectory() as t:
        read=pathlib.Path(t)/'verified'
        pull(remote,read)
        assert sha(path)==sha(read) and path.stat().st_size==read.stat().st_size
def load_manifest():
    assert safe(AUTH)
    m=json.loads(run('cat',dest('manifest.json')))
    assert re.fullmatch(r'[a-zA-Z0-9_-]{1,50}',m['release']) and m['files']
    assert len({x['path'] for x in m['files']})==len(m['files'])
    return m
def process(m,i):
    x=m['files'][i]
    assert safe(x['path']) and x['fingerprint']['ID']
    out=dest(m['release'],f'{i:04d}')
    orig=x['fingerprint']
    with tempfile.TemporaryDirectory() as t:
        t=pathlib.Path(t)
        commit=t/'driver_receipt.json'
        try:pull(out+'/driver_receipt.json',commit)
        except RuntimeError:pass
        if commit.exists():
            old=json.loads(commit.read_text())
            assert old['source']==orig and old['rules_sha256']==m['decisions_sha256'] and isinstance(old['unchanged'],bool)
            for name,hash_ in old['products'].items():
                pull(out+'/'+name,t/name)
                assert sha(t/name)==hash_
            assert stat(x['path'])==orig
            return
        kind=x['format'];assert kind in ('csv','csv.gz','parquet')
        src=t/f'original.{kind}'
        keep=t/f'retained.{kind}'
        removed=t/f'backup.{kind}'
        mask=t/'mask.gz'
        index=t/'recovery_index.csv.gz'
        receipt=t/'receipt.json'
        decisions=t/'eligibility.sqlite'
        assert stat(x['path'])==orig
        pull(x['path'],src);pull(dest('eligibility.sqlite'),decisions)
        assert src.stat().st_size==orig['Size'] and sha(src)==x['sha256']
        assert sha(decisions)==m['decisions_sha256']
        cmd=[sys.executable,'exact_filter.py','split','--input',str(src),'--keep',str(keep),'--removed',str(removed),'--mask',str(mask),'--receipt',str(receipt),'--decisions',str(decisions),'--ticker-col',x['ticker_col'],'--date-col',x['date_col'],'--recovery-index',str(index)]
        if x.get('identity_col'):cmd+=['--identity-col',x['identity_col']]
        xrun=subprocess.run(cmd,capture_output=True)
        if xrun.returncode:raise RuntimeError('Filtering or exact validation failed')
        assert all(item.is_file() for item in (keep,removed,mask,receipt))
        assert stat(x['path'])==orig
        hashes={}
        summary=json.loads(receipt.read_text())
        assert summary['status']=='validated' and summary['input_rows']==sum(summary[k] for k in ('kept_rows','excluded_rows','residual_rows'))
        unchanged=summary['input_rows']==summary['kept_rows']
        for f in ((removed,mask,receipt) if unchanged else (keep,removed,mask,receipt,index)):
            push(f,out+'/'+f.name);hashes[f.name]=sha(f)
        assert stat(x['path'])==orig
        commit.write_text(json.dumps(dict(source=orig,rules_sha256=m['decisions_sha256'],products=hashes,unchanged=unchanged)))
        push(commit,out+'/driver_receipt.json')
def publish_candidate(m):
    entries=[]; counts={}
    for i,x in enumerate(m['files']):
        source=x['fingerprint']
        assert stat(x['path'])==source
        out=dest(m['release'],f'{i:04d}')
        with tempfile.TemporaryDirectory() as t:
            t=pathlib.Path(t)
            pull(out+'/driver_receipt.json',t/'driver_receipt.json')
            r=json.loads((t/'driver_receipt.json').read_text())
            assert r['source']==source and r['rules_sha256']==m['decisions_sha256']
            kind=x['format']; assert kind in ('csv','csv.gz','parquet')
            expected={f'backup.{kind}','mask.gz','receipt.json'}
            if not r['unchanged']:expected.update((f'retained.{kind}','recovery_index.csv.gz'))
            assert set(r['products'])==expected
            for name,h in r['products'].items():
                local=t/name
                pull(out+'/'+name,local);assert sha(local)==h
                if name!='receipt.json':local.unlink()
            a=json.loads((t/'receipt.json').read_text())
            assert a['status']=='validated'
            assert a['input_rows']==sum(a[k] for k in ('kept_rows','excluded_rows','residual_rows'))
            assert r['unchanged']==(a['input_rows']==a['kept_rows'])
            c=counts.setdefault(x.get('edition',kind),dict(files=0,input_rows=0,kept_rows=0,excluded_rows=0,residual_rows=0,reused_files=0))
            c['files']+=1;c['reused_files']+=r['unchanged']
            for k in ('input_rows','kept_rows','excluded_rows','residual_rows'):c[k]+=a[k]
            entries.append(dict(source_path=x['path'],source_fingerprint=source,source_sha256=x['sha256'],format=kind,edition=x.get('edition',kind),
                active_path=x['path'] if r['unchanged'] else out+f'/retained.{kind}',
                active_sha256=x['sha256'] if r['unchanged'] else r['products'][f'retained.{kind}'],
                source_reused=r['unchanged'],receipt_path=out+'/receipt.json',recovery_path=out+f'/backup.{kind}',
                restoration_mask_path=out+'/mask.gz',removed_record_index_path=out+'/recovery_index.csv.gz' if not r['unchanged'] else None,products=r['products']))
    for x in m['files']:assert stat(x['path'])==x['fingerprint']
    with tempfile.TemporaryDirectory() as t:
        t=pathlib.Path(t)
        report=t/'candidate_report.json'
        report.write_text(json.dumps(dict(release=m['release'],per_edition=counts,verified_files=len(entries),scope='byte-verified successor candidate; no active files changed'),sort_keys=True))
        manifest=t/'candidate_manifest.json'
        manifest.write_text(json.dumps(dict(status='candidate_validated',release=m['release'],files=entries,report_sha256=sha(report)),sort_keys=True))
        push(report,dest(m['release'],report.name))
        push(manifest,dest(m['release'],manifest.name))
    print('Verified files:',len(entries))
def main():
    m=load_manifest()
    if sys.argv[1]=='plan':
        n=len(m['files'])
        # Each lane rolls immediately to its next pending file; at most six active.
        groups=[{'lane':i,'ids':','.join(map(str,range(i,n,6)))} for i in range(min(6,n))]
        with open(os.environ['GITHUB_OUTPUT'],'a') as o:o.write('matrix='+json.dumps({'include':groups})+'\n')
    elif sys.argv[1]=='worker':
        bad=[]
        for i in map(int,sys.argv[2].split(',')):
            try: process(m,i)
            except Exception:bad.append(i)
        print('Files requiring retry:',len(bad))
        if bad:raise SystemExit(1)
    elif sys.argv[1]=='finalize':
        publish_candidate(m)
    elif sys.argv[1]=='probe':
        print('Private manifest accessible:',bool(m['files']),'files:',len(m['files']))
try: main()
except Exception:
    print('Private staging guard stopped the action; no original was changed',file=sys.stderr)
    raise SystemExit(1)
