#!/usr/bin/env python3
"""Stream normalized SEC BDC TSV from ZIP to NDJSON; retain ambiguous source bytes."""
import argparse,base64,csv,io,json,sys,zipfile
from pathlib import Path
csv.field_size_limit(16_777_216)
def parse(raw, header=False):
    text=raw.decode('utf-8-sig' if header else 'utf-8')
    return next(csv.reader((text,),delimiter='\t',quotechar='"',doublequote=True,strict=True))
def read_member(z, member, recovery, audit):
    with z.open(member) as stream:
        fields=parse(next(stream),True)
        if not fields or len(set(fields))!=len(fields) or any(not f for f in fields):
            raise ValueError(f'{member}: missing or duplicate headers')
        for line, raw in enumerate(stream,2):
            audit['physical_rows']+=1
            try:
                values=parse(raw)
                if len(values)!=len(fields):
                    raise ValueError(f'{len(values)} fields, expected {len(fields)}')
                if fields[0].lower()=='adsh' and (len(values[0])!=20 or values[0][10:11]!='-' or values[0][13:14]!='-'):
                    raise ValueError('invalid accession anchor')
            except (UnicodeError,csv.Error,ValueError,StopIteration) as exc:
                audit['quarantined']+=1
                recovery.write(json.dumps(dict(member=member,physical_line=line,error=str(exc),raw_base64=base64.b64encode(raw).decode()))+'\n')
                continue
            audit['accepted']+=1
            audit['recovered_quoted_tabs']+=raw.count(b'\t')!=len(fields)-1
            yield dict(zip(fields,values))
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('archive',type=Path);p.add_argument('member');p.add_argument('--recovery',type=Path,required=True);p.add_argument('--validate-only',action='store_true');a=p.parse_args()
    st=dict(physical_rows=0,accepted=0,quarantined=0,recovered_quoted_tabs=0)
    with zipfile.ZipFile(a.archive) as z,a.recovery.open('w',encoding='utf-8') as recovery:
        for row in read_member(z,a.member,recovery,st):
            if not a.validate_only:print(json.dumps(row,ensure_ascii=False,separators=(',',':')))
    assert st['physical_rows']==st['accepted']+st['quarantined']
    print(json.dumps(dict(member=a.member,**st)),file=sys.stderr)
if __name__=='__main__':main()
