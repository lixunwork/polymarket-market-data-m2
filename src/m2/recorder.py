"""Bounded, fail-closed recorder. Receive timestamps are application-delivery timestamps."""
from __future__ import annotations
import json
import queue
import sys
import threading
import time
import uuid
from pathlib import Path
from .storage import Store, MAX_PAYLOAD, DEFAULT_PAYLOAD

class RecordingStopped(RuntimeError): pass

def boot_id():
    if sys.platform == "darwin":
        import subprocess
        identity = subprocess.check_output(
            ["/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"], text=True, timeout=3)
        return str(uuid.UUID(identity.strip()))
    return Path('/proc/sys/kernel/random/boot_id').read_text().strip()


class Recorder:
    def __init__(self, root, *, reserve_bytes=30*1024**3, queue_records=4096,
                 queue_bytes=64*1024**2, batch_records=2000, batch_bytes=8*1024**2,
                 batch_seconds=1.0, max_payload=DEFAULT_PAYLOAD, hook=None, codec="none"):
        if min(queue_records,queue_bytes,batch_records,batch_bytes,max_payload) <= 0 or batch_seconds<=0 or max_payload>MAX_PAYLOAD or queue_bytes<max_payload or batch_bytes>32*1024**2 or batch_records>16384 or queue_records>131072:
            raise ValueError('invalid bounds')
        self.store = Store(root,reserve_bytes=reserve_bytes,hook=hook,codec=codec)
        self.session = uuid.uuid4().hex
        self.boot = boot_id()
        self.store.start_session(self.session,self.boot)
        self.q = queue.Queue(maxsize=queue_records)
        self.q_limit = queue_bytes
        self.batch_records,self.batch_bytes,self.batch_seconds = batch_records,batch_bytes,batch_seconds
        self.max_payload = max_payload
        self.lock = threading.Lock()
        self.wake = threading.Event()
        self.stop = threading.Event()
        self.seq = 0
        self.frame_seqs = {}
        self.pending_bytes = 0
        self.failure = None
        self.closed = False
        self.stats = {'received':0,'admitted':0,'committed':0,'ws_messages':0,'queue_highwater_records':0,'queue_highwater_bytes':0,'rejected':0,'commit_latency_max_ns':0,'queue_wait_max_ns':0}
        self.thread = threading.Thread(target=self._writer,name='m2-segment-writer',daemon=False)
        self.thread.start()

    def _fail_locked(self, why):
        if self.failure is None:
            self.failure = str(why)
            print(json.dumps({'alert':'M2_RECORDING_STOPPED','reason':self.failure,'session_id':self.session,'last_received_seq':self.seq}),file=sys.stderr,flush=True)
        self.stop.set(); self.wake.set()

    def receive(self, source, stream_type, connection_id, payload, *, is_ws=False, received=None):
        # Call immediately after application receives full WS message/REST body.
        # No JSON parsing in L0. Exchange timestamps are extracted later by L1.
        utc, mono = received if received is not None else (time.time_ns(),time.monotonic_ns())
        if not isinstance(payload,bytes): raise TypeError('exact bytes required')
        if any(not isinstance(x,str) or not x or len(x.encode("utf-8"))>256 for x in (source,stream_type,connection_id)):
            raise ValueError("record identity out of bounds")
        with self.lock:
            if self.stop.is_set(): raise RecordingStopped(self.failure or 'closed')
            self.seq += 1
            self.stats['received'] += 1
            frame = None
            if is_ws:
                key = (source,connection_id)
                frame = self.frame_seqs.get(key,0)+1
                self.frame_seqs[key]=frame
                self.stats['ws_messages'] += 1
            if len(payload)>self.max_payload or self.q.full() or self.pending_bytes+len(payload)>self.q_limit:
                self.stats['rejected'] += 1
                self._fail_locked('oversize message' if len(payload)>self.max_payload else 'queue capacity exceeded')
                raise RecordingStopped(self.failure)
            h = {'schema_version':1,'source':source,'stream_type':stream_type,
                 'session_id':self.session,'boot_id':self.boot,'connection_id':connection_id,
                 'record_seq':self.seq,'frame_seq':frame,'recv_utc_ns':utc,'recv_mono_ns':mono,
                 'exchange_timestamp':None,'timestamp_origin':'application_message_delivery'}
            self.q.put_nowait((h,payload)); self.pending_bytes+=len(payload)
            if stream_type=='disconnect': self.frame_seqs.pop((source,connection_id),None)
            self.stats['admitted']+=1
            self.stats['queue_highwater_records']=max(self.stats['queue_highwater_records'],self.q.qsize())
            self.stats['queue_highwater_bytes']=max(self.stats['queue_highwater_bytes'],self.pending_bytes)
            self.wake.set()
            return self.seq

    def fail(self, reason):
        """Stop admission when external transport cannot deliver a complete message."""
        with self.lock: self._fail_locked(reason)

    def _writer(self):
        no=0; batch=[]; bsize=0; started=None
        try:
            while True:
                now=time.monotonic()
                if batch and (len(batch)>=self.batch_records or bsize>=self.batch_bytes or now-started>=self.batch_seconds or (self.stop.is_set() and self.q.empty())):
                    no+=1
                    ack=self.store.commit(self.session,no,batch)
                    with self.lock:
                        self.stats['committed']+=len(batch)
                        self.stats['commit_latency_max_ns']=max(self.stats['commit_latency_max_ns'],max(ack['commit_ack_mono_ns']-h['recv_mono_ns'] for h,_ in batch))
                    batch=[]; bsize=0; started=None
                    continue
                if self.stop.is_set() and self.q.empty() and not batch: break
                try:
                    h,p=self.q.get_nowait()
                except queue.Empty:
                    self.wake.wait(timeout=min(0.01,self.batch_seconds)); self.wake.clear(); continue
                with self.lock:
                    self.pending_bytes-=len(p)
                    h['dequeued_mono_ns']=time.monotonic_ns()
                    self.stats['queue_wait_max_ns']=max(self.stats['queue_wait_max_ns'],h['dequeued_mono_ns']-h['recv_mono_ns'])
                # A single bounded large message may exceed the soft batch target.
                # Flush before appending when it would grow an existing batch beyond target.
                if batch and bsize+len(p)>self.batch_bytes:
                    no+=1; ack=self.store.commit(self.session,no,batch)
                    with self.lock:
                        self.stats["committed"]+=len(batch)
                        self.stats["commit_latency_max_ns"]=max(self.stats["commit_latency_max_ns"],max(ack["commit_ack_mono_ns"]-x["recv_mono_ns"] for x,_ in batch))
                    batch=[]; bsize=0; started=None
                if not batch: started=time.monotonic()
                batch.append((h,p)); bsize+=len(p)
        except Exception as e:
            with self.lock: self._fail_locked(f'writer failure: {type(e).__name__}: {e}')
        finally:
            try:
                with self.lock: received, failure = self.seq, self.failure
                self.store.end_session(self.session,received,failure)
            except Exception as e:
                with self.lock: self._fail_locked(f'cannot persist session termination: {e}')

    def close(self):
        if not self.closed:
            with self.lock:
                self.stop.set(); self.wake.set()
            self.thread.join()
            self.store.close(); self.closed=True
        return dict(self.stats, failure=self.failure, session_id=self.session)

    def __enter__(self): return self
    def __exit__(self,*exc): self.close()
