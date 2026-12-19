"""Resume a validated CSV/Parquet export to a preconfigured private rclone remote.

This optional transfer adapter must run on a trusted private machine. It never
creates authentication, changes sharing, or uploads to GitHub. Before use,
provision two owner-only Drive destinations through the account owner's normal
rclone setup. Copying does not grant sharing; ensure existing configuration
does not point to a shared folder. Set REBUILD_CSV_REMOTE and
REBUILD_PARQUET_REMOTE through private runtime configuration, not the repo.
"""
import argparse
import concurrent.futures
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

NAME = re.compile(r"20\d{2}_(?:0[1-9]|1[0-2])_(?:Nano_Mid|Large_Mega|Unresolved)\.(?:csv(?:\.gz)?|parquet)$")

def entries(spool):
    allfiles = {}
    for manifest in sorted(spool.glob('????_??.receipt.json')):
        body = json.loads(manifest.read_text())
        month = manifest.name[:7]
        docs = body.get('files', body.get('totals'))
        if not docs:
            raise ValueError('Empty month receipt: ' + month)
        for item in docs:
            name = item['file']
            if not NAME.fullmatch(name) or not name.startswith(month + '_') or name in allfiles:
                raise ValueError('Unexpected or duplicate receipt name: ' + month)
            sha = item['sha256']
            size = int(item.get('bytes', item.get('size')))
            rows = int(item['rows'])
            if not re.fullmatch('[0-9a-f]{64}',sha) or size <= 0 or rows < 0:
                raise ValueError('Invalid receipt content: ' + month)
            allfiles[name] = {'file': name, 'size': size, 'sha256': sha, 'rows': rows}
    return allfiles

def source_ok(path, item):
    if not path.is_file() or path.is_symlink() or path.stat().st_size != item['size']:
        return False
    with path.open('rb') as fin:
        return hashlib.file_digest(fin, 'sha256').hexdigest() == item['sha256']

def rc(*args, timeout=900):
    run = subprocess.run(['rclone', '--log-level', 'ERROR', *args], capture_output=True, timeout=timeout)
    if run.returncode:
        raise RuntimeError('rclone ' + args[0] + ' failed; inspect private runner configuration')
    return run.stdout

def remote_inventory(remote):
    docs = json.loads(rc('lsjson', remote, '--files-only', '--max-depth', '1'))
    byname = {}
    for row in docs:
        name = row['Name']
        if name in byname:
            raise ValueError('Duplicate file at private destination: ' + name)
        byname[name] = row
    return byname

def remote_verify(path, item):
    with subprocess.Popen(['rclone','--log-level','ERROR','cat',path],
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
        check = hashlib.sha256()
        size = 0
        for chunk in iter(lambda: proc.stdout.read(1 << 20), b''):
            size += len(chunk)
            check.update(chunk)
        code = proc.wait()
    if code != 0:
        raise RuntimeError('Private Drive checksum read failed')
    if size != item['size'] or check.hexdigest() != item['sha256']:
        raise ValueError('Private destination differs from validated file: ' + item['file'])

def atom(path, body):
    tmp = path.with_suffix('.writing')
    with tmp.open('w') as f:
        json.dump(body,f,sort_keys=True)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)
    fd = os.open(path.parent, os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)

def send(item, spool, ledger, remotes, maps, clear):
    n = item['file']
    ext = 'csv' if n.endswith('.csv.gz') else n.rsplit('.',1)[1]
    remote = remotes[ext].rstrip('/')
    path = remote + ('/' if not remote.endswith(':') else '') + n
    local = spool / n
    receipt = ledger / (n + '.json')
    if receipt.is_file():
        checkpoint = json.loads(receipt.read_text())
        if any(checkpoint[k] != v for k,v in item.items()):
            raise ValueError('Source changed since successful checkpoint: ' + n)
        return
    if n not in maps[ext]:
        if not source_ok(local,item):
            raise ValueError('Spool failed SHA-256 validation: ' + n)
        rc('copyto', str(local), path, '--immutable', '--retries','2','--low-level-retries','4',
           '--drive-stop-on-upload-limit', '--transfers', '1')
    status = json.loads(rc('lsjson', path, '--stat'))
    if status['Name'] != n or status['Size'] != item['size']:
        raise ValueError('Destination name/size differs: ' + n)
    remote_verify(path,item)
    atom(receipt, dict(item, id=status.get('ID'), verified=True))
    if clear and local.is_file():
        if not source_ok(local,item):
            raise ValueError('Spool changed after transfer: ' + n)
        local.unlink()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--spool',type=Path,required=True)
    p.add_argument('--ledger',type=Path,required=True)
    p.add_argument('--workers',type=int,default=4)
    p.add_argument('--expected',type=int,default=438)
    p.add_argument('--purge-verified-spool',action='store_true')
    p.add_argument('--once',action='store_true')
    o=p.parse_args()
    if not 1<=o.workers<=12 or o.expected<1:
        p.error('workers 1 to 12; expected must be positive')
    remotes={x:os.getenv('REBUILD_'+x.upper()+'_REMOTE') for x in ('csv','parquet')}
    if not all(remotes.values()) or len(set(remotes.values()))!=2:
        p.error('configure two distinct private destinations in runtime environment')
    o.ledger.mkdir(parents=True,exist_ok=True)
    lock=(o.ledger/'.private-rclone.lock').open('a')
    fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
    workers=o.workers
    retries={}
    rebuild_inventory=True
    while True:
        item=entries(o.spool)
        if len(item)>o.expected:
            raise ValueError('More files than the release expects')
        todo=[x for x in item.values() if not (o.ledger/(x['file']+'.json')).is_file()]
        if not todo:
            if len(item)==o.expected:
                for ext,remote in remotes.items():
                    actual=remote_inventory(remote)
                    expect={k for k in item if k.endswith('.'+ext)}
                    if actual.keys()!=expect:
                        raise ValueError('Private destination inventory does not match release')
                    for file in expect:
                        saved=json.loads((o.ledger/(file+'.json')).read_text())
                        if actual[file]['Size']!=saved['size'] or actual[file].get('ID')!=saved.get('id') or any(saved[k]!=v for k,v in item[file].items()):
                            raise ValueError('Private destination inventory differs: '+file)
                print(f'{o.expected} private files validated',flush=True)
                return
            if o.once:
                return
            time.sleep(5)
            continue
        if rebuild_inventory:
            maps={ext:remote_inventory(remote) for ext,remote in remotes.items()}
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            done={pool.submit(send,x,o.spool,o.ledger,remotes,maps,o.purge_verified_spool):x for x in todo[:workers]}
            hadfailure=False
            for f in concurrent.futures.as_completed(done):
                n=done[f]['file']
                try:
                    f.result()
                    retries.pop(n,None)
                except (RuntimeError,OSError,subprocess.TimeoutExpired) as e:
                    hadfailure=True
                    retries[n]=retries.get(n,0)+1
                    if retries[n]>=8:
                        raise RuntimeError('Private transfer retries exhausted for '+n) from e
        rebuild_inventory=hadfailure
        if hadfailure:
            workers=max(1,workers-1)
            time.sleep(min(120,2**max(retries.values())))
        else:
            workers=min(o.workers,workers+1)

if __name__=='__main__':
    main()

