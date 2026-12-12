"""Short paced offline throughput tests. Mixed example and synthetic payloads; NOT natural load."""
import argparse
import collections
import hashlib
import json
from pathlib import Path
import random
import resource
import time
import contextlib
from m2.recorder import Recorder,RecordingStopped
from m2.storage import replay,manifest_read,sha_file


def compact(x): return json.dumps(x,separators=(',',':')).encode()

def fixtures():
    real=(Path(__file__).parent/'fixtures'/'m1-dictionary-raw-example.bin').read_bytes()
    rng=random.Random(12)
    arr=[]
    for i in range(1000):
        if i%20==0:
            # Synthetic full snapshots with a varied count of actual-shaped price levels.
            n=rng.choice([40,100,250,450]); token=str(10**75+i)
            b=compact({'event_type':'book','timestamp':'1796777058396','asset_id':token,'bids':[{'price':f'{p/1000:.3f}','size':str(rng.randrange(1,100000))} for p in range(1,n+1)],'asks':[{'price':f'{1-p/1000:.3f}','size':str(rng.randrange(1,100000))} for p in range(1,n+1)]})
            arr.append(('polymarket','synthetic_snapshot',b))
        elif i%10==1:
            b=compact({'stream':'btcusdt@trade','data':{'e':'trade','E':1796777058396+i,'s':'BTCUSDT','t':i,'p':'93451.10','q':'0.014','T':1796777058396+i,'m':False}})
            arr.append(('binance_spot','synthetic_trade',b))
        elif i%10==2:
            base=json.loads(real); base['price_changes'] *= rng.choice([2,4,8]); arr.append(('polymarket','synthetic_batch',compact(base)))
        else: arr.append(('polymarket','dictionary_example_repeated',real))
    rng.shuffle(arr)
    return arr


def main():
    p=argparse.ArgumentParser(); p.add_argument('--root',type=Path,required=True); p.add_argument('--codec',choices=('none','zstd1','zstd3'),default='zstd1'); p.add_argument('--rate',type=int,required=True); p.add_argument('--seconds',type=int,default=5); a=p.parse_args()
    if a.rate<=0 or not 1<=a.seconds<=30: p.error('invalid test limits')
    if a.root.exists(): p.error('new isolated output directory required')
    f=fixtures(); expected=[]; kinds=collections.Counter(); errors=[]
    r=Recorder(a.root,codec=a.codec,reserve_bytes=30_000_000_000,batch_records=2000,batch_bytes=8*1024**2,batch_seconds=1)
    target=a.rate*a.seconds; t0=time.monotonic(); cpu0=time.process_time()
    for i in range(target):
        if i%max(1,a.rate//200)==0:
            delay=t0+i/a.rate-time.monotonic()
            if delay>0: time.sleep(delay)
        source,kind,b=f[i%len(f)]
        try: r.receive(source,'ws_message',source+'-bench',b,is_ws=True)
        except RecordingStopped as e: errors.append(str(e)); break
        expected.append(b); kinds[kind]+=1
    send_end=time.monotonic(); stats=r.close(); t1=time.monotonic(); cpu=time.process_time()-cpu0
    # Verify all raw bytes against the original input sequence, not merely counts.
    output=[b for h,b in replay(a.root)]
    mismatches=sum(x!=y for x,y in zip(expected,output))+abs(len(expected)-len(output))
    with contextlib.closing(manifest_read(a.root)) as db:
        segs=[dict(row) for row in db.execute('SELECT * FROM segments ORDER BY rowid')]
        issues=[dict(row) for row in db.execute('SELECT * FROM issues')]
    sizes=sorted(map(len,expected)); n=len(sizes)
    def pct(q): return sizes[min(n-1,int((n-1)*q))] if n else None
    summary={'codec':a.codec,'provenance':'local sandbox; example repeated plus synthetic shaped payloads; no real market distribution or Sony performance proof', 'target_rate':a.rate,'target_duration_s':a.seconds,'target_messages':target,'actual_send_duration_s':send_end-t0,'total_duration_s':t1-t0,'offered_rate':n/(send_end-t0),'admitted':n,'committed':len(output),'byte_mismatches':mismatches,'message_kinds':dict(kinds),'payload_bytes':sum(sizes),'payload_size_bytes':{'min':pct(0),'p50':pct(.5),'p95':pct(.95),'p99':pct(.99),'max':pct(1)},'cpu_process_seconds':cpu,'one_core_percent':100*cpu/(t1-t0),'maxrss_kib_process':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'segments':len(segs),'segment_bytes':sum(x['size_bytes'] for x in segs),'manifest_issues':issues,'recorder':stats,'errors':errors}
    print(json.dumps(summary,indent=2)); assert not errors and not stats['failure'] and mismatches==0 and len(output)==target and not issues,summary
if __name__=='__main__': main()
