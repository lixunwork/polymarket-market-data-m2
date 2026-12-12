"""Offline replay and explicitly bounded public probes only."""
import argparse
import asyncio
import contextlib
import json
from pathlib import Path
from .storage import Store, manifest_read, replay
from .audit import audit
from .orderbook import Rebuilder
from .recorder import Recorder
from .feeds import feed_specs, capture_once
from .rest import capture_rest_once


def main():
    p=argparse.ArgumentParser(); sub=p.add_subparsers(dest='command',required=True)
    for name in ('inspect','recover','replay','probe','audit'):
        q=sub.add_parser(name); q.add_argument('root',type=Path)
        if name=='audit': q.add_argument('--verify',action='store_true')
        if name=='replay': q.add_argument('--token-map',type=Path,required=True)
        if name=='probe':
            q.add_argument('--rest-url',action='append',default=[])
            q.add_argument('--seconds',type=float,default=5); q.add_argument('--tokens',nargs='*',default=[])
            q.add_argument('--reserve-bytes',type=int,default=30*1024**3)
            q.add_argument('--confirm-isolated-probe',action='store_true',required=True)
    a=p.parse_args()
    if a.command=='recover':
        with Store(a.root): pass
    if a.command in ('inspect','recover'):
        with contextlib.closing(manifest_read(a.root)) as db:
            result={t:[dict(x) for x in db.execute(f'SELECT * FROM {t}')] for t in ('sessions','segments','issues')}
    elif a.command=='audit':
        result=audit(a.root,full_verify=a.verify)
    elif a.command=='replay':
        r=Rebuilder(json.loads(a.token_map.read_text()))
        for h,b in replay(a.root): r.apply(h,b)
        result=r.summary()
    else:
        if not 0<a.seconds<=30: p.error('only 0 < seconds <=30 permitted')
        if a.reserve_bytes<0: p.error('reserve must be nonnegative')
        async def run(rec):
            return await asyncio.gather(*(capture_once(rec,*x,a.seconds) for x in feed_specs(a.tokens)),return_exceptions=True)
        with Recorder(a.root,reserve_bytes=a.reserve_bytes) as rec:
            res=asyncio.run(run(rec))
            # Separate bounded REST probes; no recurring polling or long recording.
            rest=[capture_rest_once(rec,u,timeout=min(a.seconds,5)) for u in a.rest_url] if not rec.stop.is_set() else []
        result={'rest':rest,'feeds':[str(x) if isinstance(x,BaseException) else x for x in res],'recorder':rec.close(),
                'settlement_reference':'MISSING: per-market provider and permission not verified'}
    print(json.dumps(result,ensure_ascii=False,indent=2))

if __name__=='__main__': main()
