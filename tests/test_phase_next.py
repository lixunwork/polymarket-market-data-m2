"""Regression tests exercising production entry points and actual M1 large frame."""
import asyncio
import contextlib
import gzip
import hashlib
import json
import os
import signal
import sqlite3
import struct
import subprocess
import sys
import tempfile
import unittest
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

from m2.storage import Store, StorageError, DEFAULT_PAYLOAD, replay, read_records
from m2.recorder import Recorder, RecordingStopped
from m2.feeds import capture_once, capture_reconnecting
from m2.rest import capture_rest_once
from m2.codec import CODECS, COMPRESSED_MAGIC, COMPRESSED_HEADER, MAX_LOGICAL, pack, unpack
from m2.orderbook import Rebuilder
from m2.audit import audit
from test_core import rows, ws

FIXTURE=Path(__file__).parent/'fixtures'/'m1-frame-672444.bin.gz'
META=json.loads(FIXTURE.with_suffix('').with_suffix('.json').read_text())

def large():
    p=gzip.decompress(FIXTURE.read_bytes())
    assert len(p)==META['bytes']==1158192
    assert hashlib.sha256(p).hexdigest()==META['payload_sha256']
    assert len(json.loads(p))==500
    return p


class Regression(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='m2-regression-'); self.root=Path(self.tmp.name)
    def tearDown(self): self.tmp.cleanup()
    def recorder(self,**kw): return Recorder(self.root,reserve_bytes=0,**kw)
    def assert_strict_rejects_before_output(self,root=None,part=None):
        report={}; iterator=replay(root or self.root,report=report)
        with self.assertRaises(StorageError) as e: next(iterator)
        if part: self.assertIn(part,str(e.exception))
        self.assertFalse(report.get('local_integrity_passed',False))
        self.assertFalse(report.get('strict_research_admission',False))
    def write_three(self):
        with self.recorder(batch_records=1) as r:
            for b in (b'a',b'b',b'c'): ws(r,b)
    def edit(self,sql):
        with contextlib.closing(sqlite3.connect(self.root/'manifest.sqlite')) as db:
            with db: db.execute(sql)

    def test_exact_m1_500_book_frame_recorder_and_strict_replay(self):
        raw=large()
        with self.recorder() as r: ws(r,raw)
        self.assertEqual((r.stats['received'],r.stats['admitted'],r.stats['committed'],r.stats['rejected']),(1,1,1,0))
        report={}; out=list(replay(self.root,report=report)); self.assertEqual(out[0][1],raw)
        self.assertTrue(report['local_integrity_passed']); self.assertFalse(report['strict_research_admission'])
        # Feed exact batch through the production L1 entry, never manufacture valid books.
        events=json.loads(raw); tokens={e['asset_id']:'sample-outcome-not-verified' for e in events}
        rb=Rebuilder(tokens); self.assertTrue(rb.apply(*out[0])); self.assertEqual(len(rb.books),500)
        self.assertEqual(rb.counters["applied_book_events"],500); self.assertTrue(all(b.state=="SYNCING" for b in rb.books.values()))
        self.assertEqual(rb.summary()['strict_valid_events'],0)

    def test_large_rest_exact_bytes(self):
        class Response(BytesIO): status=200; headers={'Content-Length':str(META['bytes'])}
        raw=large()
        with self.recorder() as r:
            result=capture_rest_once(r,'https://clob.polymarket.com/book?token_id=123',opener=lambda *a,**k:Response(raw))
        self.assertTrue(result['ok']); self.assertEqual(list(replay(self.root))[1][1],raw)

    def test_ws_transport_limit_and_real_reconnect(self):
        # Two actual local WebSocket connections, including two large initial snapshots.
        # Localhost only: no exchange traffic, trading or proxy. Requires websockets 16.
        from websockets.asyncio.server import serve
        from websockets.asyncio.client import connect
        raw=large(); accepted=[]; connect_options=[]
        async def handler(socket):
            accepted.append(await socket.recv())
            await socket.send(raw)
            await socket.close(code=1011,reason='test reconnect')
        def connector(url,**kw):
            connect_options.append(kw)
            return connect(url,**kw)
        async def run(r):
            async with serve(handler,'127.0.0.1',0) as server:
                url='ws://127.0.0.1:'+str(server.sockets[0].getsockname()[1])
                return await capture_reconnecting(r,'polymarket',url,{'assets_ids':['123'],'type':'market'},2,connector=connector,max_attempts=2,base_backoff=.01)
        with self.recorder() as r: result=asyncio.run(run(r))
        self.assertEqual(len(result),2); self.assertTrue(all(x['received_message'] for x in result))
        self.assertEqual(len(accepted),2); self.assertEqual([x['max_size'] for x in connect_options],[DEFAULT_PAYLOAD]*2)
        self.assertEqual([x['max_queue'] for x in connect_options],[4]*2)
        report={}; data=list(replay(self.root,mode='exploratory',report=report))
        msgs=[(h,b) for h,b in data if h['stream_type']=='ws_message']
        self.assertEqual([b for h,b in msgs],[raw,raw]); self.assertEqual([h['frame_seq'] for h,b in msgs],[1,1]); self.assertNotEqual(msgs[0][0]['connection_id'],msgs[1][0]['connection_id'])
        self.assertTrue(any('disconnect' in x for x in report['issues'])); self.assert_strict_rejects_before_output(part='disconnect')

    def test_ws_transport_oversize_stops_without_fake_received_frame(self):
        from websockets.asyncio.server import serve
        from websockets.asyncio.client import connect
        raw=large()
        async def handler(socket):
            await socket.recv(); await socket.send(raw)
            await socket.wait_closed()
        async def run(r):
            async with serve(handler,'127.0.0.1',0) as server:
                url='ws://127.0.0.1:'+str(server.sockets[0].getsockname()[1])
                return await capture_once(r,'polymarket',url,{'assets_ids':['123'],'type':'market'},2,connector=connect)
        with self.recorder(max_payload=1024**2) as r: result=asyncio.run(run(r))
        self.assertFalse(result['received_message']); self.assertIn('transport message limit',r.failure)
        out=list(replay(self.root,mode='exploratory')); self.assertFalse(any(h['stream_type']=='ws_message' for h,b in out))
        self.assertTrue(any(h['stream_type']=='gap' and json.loads(b)['reason']=='WS_MESSAGE_TOO_BIG' for h,b in out))
        self.assert_strict_rejects_before_output()

    def test_large_frame_does_not_remove_bounds(self):
        with self.recorder(max_payload=DEFAULT_PAYLOAD) as r:
            with self.assertRaises(RecordingStopped): ws(r,b'x'*(DEFAULT_PAYLOAD+1))
        self.assertEqual(r.stats['rejected'],1); self.assert_strict_rejects_before_output()
        with self.assertRaises(ValueError): self.recorder(max_payload=17*1024**2)

    def test_missing_last_manifest_index_detected_before_first_yield(self):
        self.write_three(); self.edit('DELETE FROM segments WHERE segment_no=3')
        self.assertEqual(len(audit(self.root)['unindexed_artifacts']),1)
        self.assert_strict_rejects_before_output(part='unindexed')
        report={}; self.assertEqual([p for h,p in replay(self.root,mode='exploratory',report=report)],[b'a',b'b'])
        self.assertTrue(any('tail mismatch' in s for s in report['issues'])); self.assertFalse(report['strict_research_admission'])

    def test_missing_tail_even_without_orphan(self):
        self.write_three(); (self.root/'segments'/rows(self.root,'segments')[-1]['filename']).unlink()
        self.edit('DELETE FROM segments WHERE segment_no=3')
        self.assert_strict_rejects_before_output(part='tail count mismatch')

    def test_missing_middle_with_later_segment(self):
        self.write_three(); (self.root/'segments'/rows(self.root,'segments')[1]['filename']).unlink()
        self.edit('DELETE FROM segments WHERE segment_no=2')
        self.assert_strict_rejects_before_output(part='discontinuity')

    def test_known_quarantine_and_unknown_crash_tail(self):
        self.write_three(); self.edit("UPDATE sessions SET state='INTERRUPTED',last_received_seq=NULL")
        self.assert_strict_rejects_before_output(part='unknown/failed tail')
        self.edit("UPDATE segments SET status='QUARANTINED' WHERE segment_no=2")
        self.assert_strict_rejects_before_output(part='QUARANTINED')

    def test_strict_gate_rejects_incomplete_rest_link(self):
        with self.recorder() as r:
            r.receive('polymarket','rest_request','rest',b'{"url":"https://clob.polymarket.com/book?token_id=123","method":"GET"}')
            r.receive('polymarket','rest_response','rest',b'{}')
        self.assert_strict_rejects_before_output(part='incomplete or mismatched REST')

    def test_strict_gate_rejects_recorded_gap_even_with_complete_bytes(self):
        with self.recorder() as r:
            ws(r,b'one');r.receive('polymarket','gap','c',b'{"reason":"unknown upstream"}')
        self.assert_strict_rejects_before_output(part='explicit gap')

    def test_strict_offline_gate_does_not_block_live_exploration(self):
        with self.recorder() as r:
            ws(r,b'one')
            self.assert_strict_rejects_before_output(part='quiescent')
            report={}; list(replay(self.root,mode='exploratory',report=report)); self.assertTrue(report['issues'])
        self.assertEqual([p for h,p in replay(self.root)],[b'one'])

    def test_fast_startup_skips_full_hash_but_strict_detects_same_size_corruption(self):
        self.write_three(); path=self.root/'segments'/rows(self.root,'segments')[1]['filename']
        b=path.read_bytes(); path.write_bytes(b[:-1]+bytes([b[-1]^1]))
        with patch('m2.storage.sha_file',side_effect=AssertionError('unexpected full read')):
            with Store(self.root,reserve_bytes=0): pass
        self.assert_strict_rejects_before_output(part='hash mismatch')
        with Store(self.root,reserve_bytes=0,full_scrub=True): pass
        self.assertEqual(rows(self.root,'segments')[1]['status'],'QUARANTINED')

    def test_all_codecs_mixed_segments_exact_bytes_and_random_access(self):
        raw=large(); expected=[]
        for codec in CODECS:
            with self.recorder(codec=codec,batch_records=1) as r:
                for b in (b'raw\x00\xff',raw,b'last'):
                    ws(r,b);expected.append(b)
        self.assertEqual([p for h,p in replay(self.root)],expected)
        for i,row in enumerate(rows(self.root,'segments')):
            self.assertEqual(row['codec'],list(CODECS)[i//3])
            self.assertEqual(list(read_records(self.root/'segments'/row['filename']))[0][1],expected[i])
            self.assertTrue(row['logical_bytes']>0)

    def test_compressed_corruption_and_decompression_bounds(self):
        for codec in ('gzip3','zstd1','zstd3','zstd5'):
            raw=b'A'*20000; b=pack(raw,codec); self.assertEqual(unpack(b),raw)
            with self.assertRaises(ValueError):unpack(b[:-1])
            with self.assertRaises(ValueError):unpack(b+b'junk')
            cid=CODECS[codec]
            with self.assertRaises(ValueError):unpack(COMPRESSED_MAGIC+COMPRESSED_HEADER.pack(cid,MAX_LOGICAL+1)+b[len(COMPRESSED_MAGIC)+COMPRESSED_HEADER.size:])
        with self.recorder(codec='zstd3') as r: ws(r,large())
        p=self.root/'segments'/rows(self.root,'segments')[0]['filename']; data=p.read_bytes();p.write_bytes(data[:-1]+bytes([data[-1]^1]))
        self.assert_strict_rejects_before_output(part='hash mismatch')

    def test_real_sigkill_compressed_recovery(self):
        child='''from m2.recorder import Recorder\nimport os,signal,sys\ndef hook(p):\n if p==sys.argv[2]: os.kill(os.getpid(),signal.SIGKILL)\nr=Recorder(sys.argv[1],reserve_bytes=0,batch_records=1,codec=sys.argv[3],hook=hook)\nr.receive('polymarket','ws_message','c',b'exact compressed bytes',is_ws=True)\nr.close()\n'''
        for codec in ('gzip3','zstd1','zstd3','zstd5'):
            for phase in ('after_first_write','after_file_fsync','before_prepare_commit','after_prepare','after_rename','after_commit'):
                with self.subTest(codec=codec,phase=phase):
                    root=self.root/codec/phase
                    cp=subprocess.run([sys.executable,'-c',child,str(root),phase,codec],capture_output=True,timeout=10)
                    self.assertEqual(cp.returncode,-signal.SIGKILL,cp.stderr)
                    with Store(root,reserve_bytes=0): pass
                    recoverable=phase in ('after_prepare','after_rename','after_commit')
                    self.assertEqual([p for h,p in replay(root,mode='exploratory')],[b'exact compressed bytes'] if recoverable else [])
                    self.assert_strict_rejects_before_output(root,part='unknown/failed tail')
                    if recoverable: self.assertEqual(rows(root,'segments')[0]['status'],'COMMITTED')
                    else: self.assertEqual(len(rows(root,'issues')),1)

if __name__=='__main__': unittest.main()
