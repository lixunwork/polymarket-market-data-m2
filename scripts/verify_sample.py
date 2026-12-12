"""Verify the supplied immutable sample without extracting it."""
import hashlib,json,sys,zipfile
from pathlib import Path
p=Path(sys.argv[1]);expected='be111b0a65c27b174a417a3617963435ae46d22f92edf638a813e8da57854d7d'
with p.open('rb') as f:actual=hashlib.file_digest(f,'sha256').hexdigest()
assert p.stat().st_size==29979722 and actual==expected
prefix='polymarket_research_sample/'
with zipfile.ZipFile(p) as z:
    assert z.testzip() is None
    listed=set();checks=[]
    for line in z.read(prefix+'SHA256SUMS.txt').decode().splitlines():
        digest,name=line.split(maxsplit=1);name=prefix+name.removeprefix('./');listed.add(name)
        checks.append({'name':name,'sha256':digest,'match':hashlib.sha256(z.read(name)).hexdigest()==digest})
    extras=set(n for n in z.namelist() if not n.endswith('/'))-listed-{prefix+'SHA256SUMS.txt'}
assert all(x['match'] for x in checks) and not extras
print(json.dumps({'archive_sha256':actual,'size':p.stat().st_size,'crc_ok':True,'checks':len(checks),'unlisted':sorted(extras),'files':checks},indent=2))
