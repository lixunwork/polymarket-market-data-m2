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
from .runtime import run_collectors
from .codec import CODECS
from .universe import choose_plan, feeds_from_plan
from .metadata import ingest_metadata
from .external import ExternalRebuilder


def main():
    p=argparse.ArgumentParser(); sub=p.add_subparsers(dest='command',required=True)
    for name in ('inspect','recover','replay','probe','audit','collect'):
        q=sub.add_parser(name); q.add_argument('root',type=Path)
        if name=='audit': q.add_argument('--verify',action='store_true')
        if name=='replay':
            q.add_argument('--token-map',type=Path,required=True)
            q.add_argument('--mode',choices=('strict','exploratory'),default='strict')
        if name=='recover': q.add_argument('--full-scrub',action='store_true')
        if name in ('probe','collect'):
            q.add_argument('--rest-url',action='append',default=[])
            q.add_argument('--plan',type=Path)
            q.add_argument('--codec',choices=tuple(CODECS),default='none')
            q.add_argument('--seconds',type=float,default=5); q.add_argument('--tokens',nargs='*',default=[])
            q.add_argument('--reserve-bytes',type=int,default=30*1024**3)
            q.add_argument('--confirm-isolated-probe',action='store_true',required=True)
    plan_cmd=sub.add_parser('plan'); plan_cmd.add_argument('input',type=Path)
    meta_cmd=sub.add_parser('metadata'); meta_cmd.add_argument('root',type=Path); meta_cmd.add_argument('destination',type=Path); meta_cmd.add_argument('--mode',choices=('strict','exploratory'),default='strict')
    a=p.parse_args()
    if a.command=='metadata':
        print(json.dumps(ingest_metadata(a.root,a.destination,mode=a.mode),ensure_ascii=False,indent=2)); return
    if a.command=='plan':
        obj=json.loads(a.input.read_text()); print(json.dumps(choose_plan(obj['markets'],obj['groups'],obj['observed_utc_ns']),ensure_ascii=False,indent=2)); return
    if a.command=='recover':
        with Store(a.root,full_scrub=a.full_scrub): pass
    if a.command in ('inspect','recover'):
        with contextlib.closing(manifest_read(a.root)) as db:
            result={t:[dict(x) for x in db.execute(f'SELECT * FROM {t}')] for t in ('sessions','segments','issues')}
    elif a.command=='audit':
        result=audit(a.root,full_verify=a.verify)
    elif a.command=='replay':
        r=Rebuilder(json.loads(a.token_map.read_text()))
        integrity={}; external=ExternalRebuilder()
        for h,b in replay(a.root,mode=a.mode,report=integrity):
            r.apply(h,b); external.apply(h,b)
        result=dict(r.summary(),replay_integrity=integrity,external=external.summary())
    else:
        if not 0<a.seconds<=30: p.error('only 0 < seconds <=30 permitted')
        if a.reserve_bytes<0: p.error('reserve must be nonnegative')
        if a.root.exists(): p.error('new isolated data directory required')
        plan=json.loads(a.plan.read_text()) if a.plan else None
        if plan is not None and a.tokens: p.error('choose tokens or complete group plan, not both')
        specs=feeds_from_plan(plan) if plan is not None else feed_specs(a.tokens)
        async def run(rec):
            if a.command=='collect':
                stop=asyncio.Event(); timer=asyncio.get_running_loop().call_later(a.seconds,stop.set)
                try: return await run_collectors(rec,specs,stop,rest_urls=a.rest_url,plan=plan)
                finally: timer.cancel()
            return await asyncio.gather(*(capture_once(rec,*x,a.seconds) for x in specs),return_exceptions=True)
        with Recorder(a.root,reserve_bytes=a.reserve_bytes,codec=a.codec) as rec:
            res=asyncio.run(run(rec))
            # Separate bounded REST probes; no recurring polling or long recording.
            rest=[capture_rest_once(rec,u,timeout=min(a.seconds,5)) for u in a.rest_url] if a.command=='probe' and not rec.stop.is_set() else []
        result={'rest':rest,'feeds':res if a.command=='collect' else [str(x) if isinstance(x,BaseException) else x for x in res],'recorder':rec.close(),
                'settlement_reference':'MISSING: per-market provider and permission not verified'}
    print(json.dumps(result,ensure_ascii=False,indent=2))

if __name__=='__main__': main()
