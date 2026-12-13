import asyncio
import contextlib
import errno
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from m2.storage import Store, StorageError, AlreadyRunning, manifest_read, replay, read_records
from m2.recorder import Recorder, RecordingStopped
from m2.orderbook import Rebuilder
from m2.metadata import token_map, observation
from m2.feeds import capture_once, feed_specs
from m2.audit import audit
from m2.rest import capture_rest_once


def rows(root, table):
    with contextlib.closing(manifest_read(root)) as db:
        return [dict(r) for r in db.execute(f'SELECT * FROM {table} ORDER BY rowid')]


def ws(rec, payload, conn='c', source='polymarket'):
    return rec.receive(source, 'ws_message', conn, payload, is_ws=True)


def msg(event):
    return json.dumps(event, separators=(',', ':')).encode()


def book(token='a', ts='1000'):
    return {'event_type':'book','asset_id':token,'timestamp':ts,
            'bids':[{'price':'0.4','size':'12'},{'price':'0.3','size':'2'}],
            'asks':[{'price':'0.6','size':'9'},{'price':'0.7','size':'7'}]}


def delta(changes, ts='1001'):
    return {'event_type':'price_change','timestamp':ts,'price_changes':changes}


def change(token='a', price='0.4', size='3', side='BUY', **extra):
    return dict(asset_id=token,price=price,size=size,side=side,**extra)


class LocalCase(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='m2-test-')
        self.root=Path(self.temp.name)
    def tearDown(self): self.temp.cleanup()
    def rec(self, **kw): return Recorder(self.root,reserve_bytes=0,**kw)
    def replay_books(self):
        r=Rebuilder({'a':'YES','b':'NO','x':'nonstandard outcome'})
        for h,p in replay(self.root): r.apply(h,p)
        return r

    def test_exact_bytes_and_segment_boundaries(self):
        raw=[b'  [ 1 ]\n',b'\x00\xff\x80',b'',b'{}',b'\r\n PONG ']
        with self.rec(batch_records=2) as r:
            for b in raw: ws(r,b)
        self.assertEqual([p for h,p in replay(self.root)],raw)
        self.assertEqual([h['frame_seq'] for h,p in replay(self.root)],list(range(1,6)))
        s=rows(self.root,'segments')
        self.assertEqual([x['count'] for x in s],[2,2,1])
        for x in s:
            p=self.root/'segments'/x['filename']; self.assertEqual(hashlib.sha256(p.read_bytes()).hexdigest(),x['sha256'])
        self.assertEqual(len(list((self.root/'segments').iterdir())),len(s))

    def test_restart_session_and_connection_sequence(self):
        with self.rec() as a:
            ws(a,b'a','c1'); ws(a,b'b','c2'); ws(a,b'c','c1'); a.receive('polymarket','disconnect','c1',b'{}')
        with self.rec() as b: ws(b,b'd','c1')
        out=list(replay(self.root,mode="exploratory")); self.assertEqual([h['frame_seq'] for h,p in out],[1,1,2,None,1]); self.assertEqual([h['record_seq'] for h,p in out],[1,2,3,4,1]); self.assertNotEqual(a.session,b.session); self.assertEqual(a.boot,b.boot)
        self.assertEqual([s['state'] for s in rows(self.root,'sessions')],['CLOSED','CLOSED'])

    def test_duplicate_writer_refused(self):
        with self.rec() as r:
            with self.assertRaises(AlreadyRunning): Store(self.root,reserve_bytes=0)
            ws(r,b'abc')
        self.assertEqual(len(list(replay(self.root))),1)

    def test_duplicate_writer_cross_process(self):
        with self.rec():
            cp=subprocess.run([sys.executable,'-c','from m2.storage import Store; import sys; Store(sys.argv[1],reserve_bytes=0)',str(self.root)],capture_output=True,timeout=10)
            self.assertNotEqual(cp.returncode,0); self.assertIn(b'AlreadyRunning',cp.stderr)

    def test_disk_reserve(self):
        with Recorder(self.root,reserve_bytes=10**30,batch_records=1) as r:
            ws(r,b'one')
        self.assertIn('disk reserve',r.failure)
        self.assertEqual(rows(self.root,'segments'),[])
        self.assertEqual(rows(self.root,'sessions')[0]['state'],'FAILED')

    def test_enospc_before_prepare(self):
        def fail(phase):
            if phase=='after_first_write': raise OSError(errno.ENOSPC,'injected disk full')
        with self.rec(batch_records=1,hook=fail) as r: ws(r,b'one')
        self.assertIn('injected disk full',r.failure)
        self.assertEqual(rows(self.root,'sessions')[0]['state'],'FAILED')
        with Store(self.root,reserve_bytes=0): pass
        self.assertEqual(len(rows(self.root,'issues')),1); self.assertEqual(rows(self.root,'segments'),[])

    def test_queue_overflow_fails_closed(self):
        writing=threading.Event(); release=threading.Event()
        def hold(phase):
            if phase=='after_first_write' and not writing.is_set():
                writing.set(); release.wait(5)
        r=self.rec(queue_records=1,batch_records=1,hook=hold)
        try:
            ws(r,b'a'); self.assertTrue(writing.wait(5)); ws(r,b'b')
            with self.assertRaises(RecordingStopped): ws(r,b'c')
            with self.assertRaises(RecordingStopped): ws(r,b'd')
        finally: release.set(); stats=r.close()
        self.assertEqual(stats['received'],3); self.assertEqual(stats['rejected'],1); self.assertEqual(stats['committed'],2)
        self.assertEqual([p for h,p in replay(self.root,mode="exploratory")],[b'a',b'b'])
        self.assertEqual(rows(self.root,'sessions')[0]['last_received_seq'],3)
        self.assertEqual(rows(self.root,'sessions')[0]['state'],'FAILED')

    def test_byte_capacity_and_oversize(self):
        with self.rec(max_payload=5,queue_bytes=20) as r:
            with self.assertRaises(RecordingStopped): ws(r,b'123456')
        self.assertEqual(r.stats['rejected'],1); self.assertEqual(r.stats['committed'],0)

    def test_truncated_committed_segment_not_rehashed_as_valid(self):
        with self.rec() as r: ws(r,b'hello')
        before=rows(self.root,'segments')[0]; p=self.root/'segments'/before['filename']; p.write_bytes(p.read_bytes()[:-1])
        with Store(self.root,reserve_bytes=0): pass
        after=rows(self.root,'segments')[0]
        self.assertEqual(after['sha256'],before['sha256']); self.assertEqual(after['status'],'QUARANTINED')
        with self.assertRaises(StorageError): list(replay(self.root))

    def test_unindexed_file_is_evidence_not_admitted(self):
        with self.rec() as r: ws(r,b'ok')
        original=self.root/'segments'/rows(self.root,'segments')[0]['filename']; duplicate=original.with_name('orphan.seg'); duplicate.write_bytes(original.read_bytes())
        with Store(self.root,reserve_bytes=0): pass
        issues=rows(self.root,'issues'); self.assertEqual(len(issues),1); self.assertEqual(issues[0]['evidence_origin'],'recovery_observation')
        self.assertEqual([p for h,p in replay(self.root,mode="exploratory")],[b'ok']); self.assertTrue(duplicate.exists())
        with Store(self.root,reserve_bytes=0): pass
        self.assertEqual(len(rows(self.root,'issues')),1)

    def test_duplicate_final_and_partial_quarantined(self):
        with self.rec() as r: ws(r,b'ok')
        p=self.root/'segments'/rows(self.root,'segments')[0]['filename']; p.with_name(p.name+'.part').write_bytes(p.read_bytes())
        with Store(self.root,reserve_bytes=0): pass
        self.assertEqual(rows(self.root,'segments')[0]['status'],'QUARANTINED')

    def test_real_sigkill_commit_boundaries(self):
        # Real OS process termination at six protocol checkpoints, never the host or other services.
        child='''from m2.recorder import Recorder\nimport os,signal,sys,time\ndef hook(p):\n if p==sys.argv[2]: os.kill(os.getpid(),signal.SIGKILL)\nr=Recorder(sys.argv[1],reserve_bytes=0,batch_records=1,hook=hook)\nr.receive('polymarket','ws_message','c',b'\\x00 exact \\xff',is_ws=True)\nr.close()\n'''
        for phase in ('after_first_write','after_file_fsync','before_prepare_commit','after_prepare','after_rename','after_commit'):
            with self.subTest(phase=phase):
                root=self.root/phase
                cp=subprocess.run([sys.executable,'-c',child,str(root),phase],capture_output=True,timeout=10)
                self.assertEqual(cp.returncode,-signal.SIGKILL,cp.stderr)
                with Store(root,reserve_bytes=0): pass
                self.assertEqual(rows(root,'sessions')[0]['state'],'INTERRUPTED')
                after=phase in ('after_prepare','after_rename','after_commit')
                self.assertEqual([p for h,p in replay(root,mode="exploratory")],[b'\x00 exact \xff'] if after else [])
                seg=rows(root,'segments')
                if after:
                    self.assertEqual(seg[0]['status'],'COMMITTED'); self.assertEqual(seg[0]['recovered'],int(phase!='after_commit'))
                else:
                    self.assertEqual(seg,[]); self.assertEqual(len(rows(root,'issues')),1)
                with Recorder(root,reserve_bytes=0) as r: ws(r,b'new session')
                self.assertEqual(list(replay(root,mode="exploratory"))[-1][1],b'new session')

    def test_l1_process_can_read_commits_while_l0_open(self):
        with self.rec(batch_records=1) as r:
            ws(r,msg(book())); deadline=time.monotonic()+3
            while r.stats['committed']<1 and time.monotonic()<deadline: time.sleep(.005)
            self.assertEqual(r.stats['committed'],1)
            m=self.root/'tokens.json'; m.write_text('{"a":"YES"}')
            cp=subprocess.run([sys.executable,'-m','m2.cli','replay',str(self.root),'--token-map',str(m),'--mode','exploratory'],capture_output=True,timeout=10)
            self.assertEqual(cp.returncode,0,cp.stderr); self.assertEqual(json.loads(cp.stdout)['books']['a']['state'],'SYNCING')
            ws(r,msg(delta([change()])))
        self.assertEqual(len(list(replay(self.root))),2)

    def test_absolute_size_delete_and_fixed_tokens(self):
        with self.rec() as r:
            ws(r,msg([book('x'),book('b'),book('a')]))
            ws(r,msg(delta([change('a',size='3'),change('b',price='0.3',size='0'),change('x',size='8')])))
        out=self.replay_books().summary()['books']; self.assertEqual(out['a']['bids']['0.4'],'3'); self.assertNotIn('0.3',out['b']['bids']); self.assertEqual(out['x']['bids']['0.4'],'8'); self.assertEqual(out['x']['outcome'],'nonstandard outcome'); self.assertIsNone(out['a']['interval_id'])

    def test_invalid_multi_token_delta_atomic(self):
        with self.rec() as r:
            ws(r,msg([book('a'),book('b')]))
            ws(r,msg(delta([change('a',size='100'),change('b',side='BAD')])))
        out=self.replay_books(); self.assertEqual(str(out.books['a'].bids[next(p for p in out.books['a'].bids if str(p)=='0.4')]),'12'); self.assertEqual(out.books['a'].state,'POLLUTED'); self.assertEqual(out.books['b'].state,'POLLUTED')

    def test_rest_snapshot_does_not_replace_ws(self):
        with self.rec() as r:
            ws(r,msg(book())); ws(r,msg(delta([change(size='3')])))
            r.receive('polymarket','rest_response','rest',msg(book(ts='999')))
        rb=Rebuilder({'a':'YES'})
        for h,p in replay(self.root,mode='exploratory'): rb.apply(h,p)
        out=rb.summary()['books']['a']; self.assertEqual(out['bids']['0.4'],'3')

    def test_disconnect_requires_new_snapshot_and_new_candidate(self):
        with self.rec() as r:
            ws(r,msg(book())); r.receive('polymarket','disconnect','c',b'{}'); ws(r,msg(delta([change()])),'new'); ws(r,msg(book(ts='1002')),'new')
        rb=Rebuilder({'a':'YES'}); records=list(replay(self.root,mode="exploratory")); rb.apply(*records[0]); first=rb.books['a'].candidate_interval_id; rb.apply(*records[1]); self.assertIsNone(rb.books['a'].candidate_interval_id); self.assertFalse(rb.apply(*records[2])); self.assertTrue(rb.apply(*records[3])); self.assertNotEqual(first,rb.books['a'].candidate_interval_id); self.assertIsNone(rb.books['a'].interval_id)

    def test_depth_compare_checks_nonbest(self):
        with self.rec() as r: ws(r,msg(book()))
        rb=self.replay_books(); ref=book(); ref['bids'][1]['size']='500'
        self.assertFalse(rb.compare_depth('a',ref,comparable=True)['full_depth_equal']); self.assertEqual(rb.books['a'].state,'POLLUTED'); self.assertEqual(rb.counters['full_depth_mismatched'],1)

    def test_best_mismatch_rejects_batch(self):
        with self.rec() as r:
            ws(r,msg(book())); ws(r,msg(delta([change(best_bid='0.3',best_ask='0.6')])))
        rb=self.replay_books(); self.assertEqual(rb.books['a'].state,'POLLUTED'); self.assertEqual(rb.counters['best_mismatched'],1)

    def test_candidate_replay_identity_is_deterministic(self):
        with self.rec() as r: ws(r,msg(book()))
        one=self.replay_books().books['a'].candidate_interval_id
        two=self.replay_books().books['a'].candidate_interval_id
        self.assertIsNotNone(one); self.assertEqual(one,two)

    def test_metadata_observation_not_effective_time(self):
        m={'conditionId':'condition','clobTokenIds':'["a","b"]','outcomes':'["Rise","Fall"]','fee':1}
        v1=observation(m,100); v2=observation(dict(m,fee=2),200,v1)
        self.assertNotEqual(v1['version'],v2['version']); self.assertEqual(v2['change_observation_interval_ns'],[100,200]); self.assertTrue(v2['effective_time_unknown']); self.assertEqual(v2['token_outcomes'],{'a':'Rise','b':'Fall'})
        with self.assertRaises(ValueError): token_map(dict(m,clobTokenIds='["a","a"]'))

    def test_audit_denominator_does_not_hide_unindexed_final(self):
        with self.rec() as r: ws(r,b'abc')
        p=self.root/'segments'/rows(self.root,'segments')[0]['filename']; p.with_name('orphan.seg').write_bytes(p.read_bytes())
        a=audit(self.root,full_verify=True)
        self.assertEqual(a['manifest_coverage_of_physical_final_files'],{'numerator':1,'denominator':2,'unindexed_or_not_committed':1})
        self.assertEqual(a['unresolved_unindexed_artifacts'],['orphan.seg'])
        with Store(self.root,reserve_bytes=0): pass
        a=audit(self.root,full_verify=True)
        self.assertEqual(a['unresolved_unindexed_artifacts'],[]); self.assertEqual(a['unindexed_artifacts'],['orphan.seg']); self.assertEqual(a['hash_checks'],{'matched':1,'failed':0,'unchecked':0}); self.assertFalse(a['strict_admission'])

    def test_rest_bytes_and_http_error_evidence(self):
        from io import BytesIO
        class Response(BytesIO):
            status=429; headers={'Content-Type':'application/json','Retry-After':'2'}
        raw=b'  {"error": "rate limit"}\n'
        with self.rec() as r:
            result=capture_rest_once(r,'https://api.binance.com/api/v3/time',opener=lambda *a,**k:Response(raw))
        self.assertFalse(result['ok']); self.assertEqual(result['status'],429)
        out=list(replay(self.root)); self.assertEqual(out[1][1],raw); self.assertEqual(json.loads(out[2][1])['status'],429)

    def test_rest_missing_body_is_a_gap(self):
        def fail(*a,**k): raise TimeoutError('injected timeout')
        with self.rec() as r:
            result=capture_rest_once(r,'https://gamma-api.polymarket.com/markets/keyset?limit=1',opener=fail)
        self.assertFalse(result['ok']); out=list(replay(self.root,mode="exploratory")); self.assertEqual([h['stream_type'] for h,p in out],['rest_request','gap'])
        self.assertTrue(json.loads(out[1][1])['upstream_body_unknown'])

    def test_rest_truncated_body_is_not_marked_complete(self):
        from io import BytesIO
        class Response(BytesIO):
            status=200; headers={'Content-Length':'100','Set-Cookie':'not-recorded'}
        with self.rec() as r:
            result=capture_rest_once(r,'https://api.binance.com/api/v3/time',opener=lambda *a,**k:Response(b'{'))
        self.assertFalse(result['ok']); out=list(replay(self.root,mode="exploratory")); self.assertEqual([h['stream_type'] for h,p in out],['rest_request','rest_partial_response','gap']); self.assertEqual(out[1][1],b'{'); self.assertEqual(json.loads(out[2][1])['expected_bytes'],100)

    def test_rest_oversize_is_not_silently_truncated(self):
        from io import BytesIO
        class Response(BytesIO):
            status=200; headers={}
        with self.rec(max_payload=512) as r:
            result=capture_rest_once(r,'https://api.binance.com/api/v3/time',opener=lambda *a,**k:Response(b'x'*513))
        self.assertFalse(result['ok']); out=list(replay(self.root,mode="exploratory")); self.assertEqual([h['stream_type'] for h,p in out],['rest_request','gap'])
        self.assertTrue(json.loads(out[1][1])['captured_prefix_not_admitted'])

    def test_rest_rejects_nonpublic_endpoint(self):
        with self.rec() as r:
            with self.assertRaises(ValueError): capture_rest_once(r,'https://clob.polymarket.com/order')
            with self.assertRaises(ValueError): capture_rest_once(r,'https://api.binance.com.evil.invalid/api/v3/time')
        self.assertEqual(list(replay(self.root)),[])

    def test_feed_fake_connection_records_exact_bytes_and_disconnect(self):
        class Fake:
            async def __aenter__(self): return self
            async def __aexit__(self,*exc): pass
            async def send(self,x): self.sent=x
            async def recv(self,decode):
                self.assert_decode=decode
                if hasattr(self,'done'): raise ConnectionError('injected disconnect')
                self.done=True; return b'   {"x":1}\n'
        fake=Fake()
        with self.rec() as r:
            result=asyncio.run(capture_once(r,'polymarket','wss://example.invalid',{'type':'market','assets_ids':['123']},1,connector=lambda *a,**k:fake))
        self.assertTrue(result['received_message']); self.assertIn('injected disconnect',result['reason']); records=list(replay(self.root,mode="exploratory")); self.assertEqual([h['stream_type'] for h,p in records],['connection_attempt','connection_open','subscription_attempt','subscription_sent','ws_message','disconnect']); self.assertEqual(records[4][1],b'   {"x":1}\n'); self.assertFalse(fake.assert_decode)

if __name__=='__main__': unittest.main()
