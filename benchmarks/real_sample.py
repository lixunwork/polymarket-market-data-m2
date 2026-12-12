"""M1 engineering-only benchmark using production Recorder and replay."""
import argparse, base64, contextlib, gzip, hashlib, json, random, resource, time, zipfile
from pathlib import Path
from m2.recorder import Recorder, RecordingStopped
from m2.storage import Store, manifest_read, replay, read_records, sha_file
from m2.codec import CODECS, libzstd
from m2.audit import audit
SAMPLE_SHA='be111b0a65c27b174a417a3617963435ae46d22f92edf638a813e8da57854d7d'
GROUPS=('normal_A','normal_B','anomaly_C')
PREFIX='polymarket_research_sample/'

def sample_payloads(archive,group):
    if group not in GROUPS: raise ValueError('only engineering WS sample groups')
    with zipfile.ZipFile(archive) as z:
        manifest={p.removeprefix('./'):h for h,p in (line.split(maxsplit=1) for line in z.read(PREFIX+'SHA256SUMS.txt').decode().splitlines())}
        members=sorted(n for n in z.namelist() if n.startswith(PREFIX+'samples/'+group+'/') and n.endswith('.jsonl.gz'))
        if not members: raise ValueError('sample group missing')
        for member in members:
            raw=z.read(member)
            if hashlib.sha256(raw).hexdigest()!=manifest[member.removeprefix(PREFIX)]: raise ValueError('sample segment hash mismatch')
            with gzip.GzipFile(fileobj=__import__('io').BytesIO(raw)) as f:
                for line in f:
                    row=json.loads(line)
                    if row.get('record_type')=='ws_capture_raw': yield base64.b64decode(row['raw_b64'],validate=True)

def fingerprint(p): return hashlib.sha256(p).digest()
def percentile(xs,q): return sorted(xs)[int((len(xs)-1)*q)] if xs else None

def run(a):
    if sha_file(a.sample)!=SAMPLE_SHA: raise ValueError('archive hash mismatch')
    if a.root.exists(): raise ValueError('isolated new output directory required')
    groups=GROUPS if a.group=='mixed' else (a.group,)
    frames=[p for g in groups for p in sample_payloads(a.sample,g)]
    if a.rate:
        # Deterministic cycling through original-order groups; not actual arrival cadence.
        original=frames;frames=[original[i%len(original)] for i in range(a.rate*a.seconds)]
        if a.group=='mixed' and len(frames)>1: frames[len(frames)//2]=max(original,key=len)
    rss_before=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    sizes=list(map(len,frames));expected=list(map(fingerprint,frames));n=len(frames)
    r=Recorder(a.root,reserve_bytes=0,codec=a.codec,batch_records=1000,batch_seconds=a.batch_seconds,batch_bytes=8*1024**2)
    t0=time.monotonic();cpu0=time.process_time();errors=[];producer_wait=0.;accepted=0
    try:
        for i,p in enumerate(frames):
            if a.rate and i%max(1,a.rate//200)==0:
                delay=t0+i/a.rate-time.monotonic()
                if delay>0:time.sleep(delay)
            if not a.rate:
                tw=time.monotonic()
                while r.q.qsize()>=2000 or r.pending_bytes>=32*1024**2:
                    if r.stop.is_set():raise RecordingStopped(r.failure)
                    time.sleep(.001)
                producer_wait+=time.monotonic()-tw
            r.receive('polymarket','ws_message','engineering-sample',p,is_ws=True);accepted+=1
    except RecordingStopped as e:errors.append(str(e))
    finally:send_end=time.monotonic();stats=r.close();end=time.monotonic();cpu=time.process_time()-cpu0
    rss_after_write=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    with contextlib.closing(manifest_read(a.root)) as db:segs=[dict(row) for row in db.execute('SELECT * FROM segments ORDER BY rowid')]
    actual=[];read_start=time.monotonic();read_cpu=time.process_time()
    for seg in segs:
        for _,p in read_records(a.root/'segments'/seg['filename']):actual.append(fingerprint(p))
    read_duration=time.monotonic()-read_start;read_cpu=time.process_time()-read_cpu
    strict_report={};strict_start=time.monotonic();strict_actual=[fingerprint(p) for _,p in replay(a.root,report=strict_report)];strict_sec=time.monotonic()-strict_start
    mismatch=sum(x!=y for x,y in zip(expected,actual))+abs(len(expected)-len(actual));strict_mismatch=sum(x!=y for x,y in zip(expected,strict_actual))+abs(len(expected)-len(strict_actual))
    picks=random.Random(12).sample(segs,min(30,len(segs)));random_ms=[]
    for seg in picks:
        t=time.monotonic();path=a.root/'segments'/seg['filename'];Store.validate(path,seg);next(read_records(path));random_ms.append((time.monotonic()-t)*1000)
    t=time.monotonic()
    with Store(a.root,reserve_bytes=0):pass
    recover_fast=time.monotonic()-t;t=time.monotonic()
    with Store(a.root,reserve_bytes=0,full_scrub=True):pass
    recover_full=time.monotonic()-t
    stored=sum(s['size_bytes'] for s in segs);logical=sum(s['logical_bytes'] for s in segs)
    report={'scope':'real M1 WS bytes only; sandbox; M1 completeness NOT certified; no historical strategy use','group':a.group,'codec':a.codec,'target_rate':a.rate,'batch_seconds':a.batch_seconds,'target_seconds':a.seconds if a.rate else None,'records_expected':n,'records_admitted':accepted,'records_read':len(actual),'byte_mismatches':mismatch,'strict_replay_mismatches':strict_mismatch,'payload_bytes':sum(sizes),'payload_size':{k:percentile(sizes,q) for k,q in [('min',0),('p50',.5),('p95',.95),('p99',.99),('max',1)]},'stored_bytes':stored,'logical_bytes':logical,'compression_ratio':logical/stored,'send_seconds':send_end-t0,'total_write_seconds':end-t0,'throughput_records_s':accepted/(end-t0),'logical_write_MiB_s':logical/(end-t0)/1024**2,'producer_wait_seconds':producer_wait,'cpu_process_seconds':cpu,'one_core_percent':100*cpu/(end-t0),'maxrss_before_write_kib':rss_before,'maxrss_after_write_kib':rss_after_write,'maxrss_final_kib':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'sequential_read_seconds':read_duration,'sequential_read_cpu_seconds':read_cpu,'logical_read_MiB_s':logical/read_duration/1024**2,'strict_replay_seconds':strict_sec,'strict_gate':strict_report,'random_segment_read_samples':len(random_ms),'random_verified_first_record_p50_ms':percentile(random_ms,.5),'random_verified_first_record_p95_ms':percentile(random_ms,.95),'fast_startup_seconds':recover_fast,'full_scrub_startup_seconds':recover_full,'segments':len(segs),'stats':stats,'errors':errors,'audit':audit(a.root,full_verify=True),'zstd_version':libzstd().ZSTD_versionString().decode() if a.codec.startswith('zstd') else None}
    print(json.dumps(report,indent=2));assert not errors and not stats['failure'] and mismatch==strict_mismatch==0 and len(actual)==n

def main():
    p=argparse.ArgumentParser();p.add_argument('--sample',type=Path,required=True);p.add_argument('--root',type=Path,required=True);p.add_argument('--group',choices=(*GROUPS,'mixed'),required=True);p.add_argument('--codec',choices=tuple(CODECS),required=True);p.add_argument('--rate',type=int,default=0);p.add_argument('--seconds',type=int,default=5);p.add_argument('--batch-seconds',type=float,default=30);a=p.parse_args()
    if a.rate<0 or a.rate>4000 or not 1<=a.seconds<=30 or not .1<=a.batch_seconds<=30:p.error('isolated benchmark limits')
    run(a)
if __name__=='__main__':main()
