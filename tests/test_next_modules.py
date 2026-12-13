import asyncio, contextlib, hashlib, json, sqlite3, tempfile, unittest
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from m2.recorder import Recorder
from m2.storage import replay,canonical
from m2.runtime import run_collectors
from m2.feeds import supervise_feed
from m2.rest import capture_rest_once
from m2.orderbook import Rebuilder
from m2.metadata import MetadataHistory,ingest_metadata
from m2.universe import choose_plan,feeds_from_plan
from m2.quality import coverage
from m2.external import ExternalRebuilder
from m2.time_sync import observe_clock
from test_core import ws,msg,book

class Case(unittest.TestCase):
    def setUp(self):self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()
    def rec(self,**kw):return Recorder(self.root/'raw',reserve_bytes=0,**kw)
    def rest(self,r,url,obj):
        class R(BytesIO):status=200;headers={}
        return capture_rest_once(r,url,opener=lambda *a,**k:R(msg(obj)))
    def records(self):return list(replay(self.root/'raw',mode='exploratory'))
    def test_multi_source_continuous_supervision_and_stop(self):
        # Real local sockets: two distinct concurrent public-shaped feeds. Reconnects are bounded by test stop.
        from websockets.asyncio.server import serve
        from websockets.asyncio.client import connect
        attempts=[]
        async def handler(s):
            attempts.append(s.request.path);await s.send(b'original '+s.request.path.encode());await s.close(code=1011,reason='test retry')
        async def run(r):
            async with serve(handler,'127.0.0.1',0) as server:
                base='ws://127.0.0.1:'+str(server.sockets[0].getsockname()[1]);stop=asyncio.Event()
                t=asyncio.get_running_loop().call_later(.25,stop.set)
                try:return await run_collectors(r,[('binance_spot',base+'/spot',None),('binance_futures_public',base+'/future',None)],stop,connector=connect,clock_observer=lambda:{'ntp_synchronized':None},backoff=.03)
                finally:t.cancel()
        with self.rec() as r: outcome=asyncio.run(run(r))
        self.assertFalse(outcome['side_errors']);self.assertTrue(all(x['attempts']>=2 for x in outcome['feeds']))
        records=self.records(); self.assertTrue(any(h['stream_type']=='clock_observation' for h,p in records));self.assertEqual({p for h,p in records if h['stream_type']=='ws_message'},{b'original /spot',b'original /future'})
    def test_access_denial_does_not_retry(self):
        class Denied(Exception):response=SimpleNamespace(status_code=429)
        class Fake:
            async def __aenter__(self):raise Denied('rate limited')
            async def __aexit__(self,*a):pass
        with self.rec() as r:
            async def run():return await supervise_feed(r,'binance_spot','wss://example.invalid',None,asyncio.Event(),connector=lambda *a,**k:Fake(),base_backoff=.01)
            result=asyncio.run(run())
        self.assertEqual(result['attempts'],1);self.assertEqual(result['last']['http_status'],429);self.assertTrue(result['halted'])
    def test_recorded_rest_full_depth_match_and_nonbest_mismatch(self):
        a=book('123');a.update(market='condition',hash='same-state');b=dict(a);b['bids']=[dict(x) for x in a['bids']];b['bids'][1]['size']='100'
        with self.rec() as r:
            ws(r,msg(a));self.rest(r,'https://clob.polymarket.com/book?token_id=123',a);self.rest(r,'https://clob.polymarket.com/book?token_id=123',b)
        rb=Rebuilder({'123':'YES'})
        for h,p in self.records():rb.apply(h,p)
        self.assertEqual(rb.counters['recorded_depth_aligned'],2);self.assertEqual(rb.counters['recorded_depth_matched'],1);self.assertEqual(rb.counters['full_depth_mismatched'],1);self.assertEqual(rb.books['123'].state,'POLLUTED');self.assertEqual(rb.summary()['strict_valid_events'],0)
    def test_unaligned_rest_never_overwrites_or_counts_as_match(self):
        a=book('123');a.update(market='condition',hash='same-state');b=dict(a,timestamp='999',hash='old')
        with self.rec() as r:
            ws(r,msg(a));self.rest(r,'https://clob.polymarket.com/book?token_id=123',b)
        rb=Rebuilder({'123':'YES'})
        for h,p in self.records():rb.apply(h,p)
        self.assertEqual(rb.counters['recorded_depth_unaligned'],1);self.assertEqual(rb.counters['full_depth_compared'],0);self.assertEqual(rb.books['123'].exchange_timestamp_ms,1000);self.assertIsNone(rb.books['123'].interval_id)
    def test_metadata_history_actual_recorded_rest_and_no_future(self):
        a={'conditionId':'condition','clobTokenIds':'["123","456"]','outcomes':'["Yes","No"]','fee':1}
        with self.rec() as r:
            self.rest(r,'https://gamma-api.polymarket.com/events/keyset?limit=1',[{'id':'event-1','markets':[a]}]);self.rest(r,'https://gamma-api.polymarket.com/markets/keyset?limit=1',[dict(a,fee=2)]);self.rest(r,'https://clob.polymarket.com/fee-rate?token_id=123',{'fee_rate_bps':10})
        dest=self.root/'derived.sqlite';res=ingest_metadata(self.root/'raw',dest);self.assertEqual(res['counts'],{'markets':2,'parameters':1,'rejected':0})
        with MetadataHistory(dest) as m:
            old=m.as_of_record(r.session,'condition',2);new=m.as_of_record(r.session,'condition',5);self.assertEqual(old['raw']['fee'],1);self.assertEqual(old['parent_event']['id'],'event-1');self.assertEqual(new['raw']['fee'],2);self.assertTrue(new['effective_time_unknown']);self.assertIsNone(m.as_of_record(r.session,'condition',1))
    def test_group_capacity_and_missing_group_leg(self):
        def m(cid,i):return {'raw':{'conditionId':cid,'clobTokenIds':[str(i),str(i+1)],'outcomes':['Yes','No']},'metadata_version':'v','observed_utc_ns':1,'close_utc_ns':100,'active':True}
        markets={'a':m('a',100),'b':m('b',200),'c':m('c',300)};groups=[{'group_id':'A','conditions':['a'],'pool':'A','relationship_verified':True},{'group_id':'AB','conditions':['a','b'],'pool':'B','relationship_verified':True},{'group_id':'C-missing','conditions':['c','d'],'pool':'B','relationship_verified':True}]
        plan=choose_plan(markets,groups,10,condition_cap=2,token_cap=4);self.assertEqual(plan['selected_conditions'],2);self.assertEqual(plan['connections'][0]['conditions'],['a','b']);self.assertEqual(len(plan['rejected_groups']),1);self.assertEqual(feeds_from_plan(plan)[0][2]['assets_ids'],['100','101','200','201'])
        p=choose_plan(markets,groups,10,condition_cap=1,token_cap=4);self.assertEqual(p['selected_conditions'],0)
        plan['connections'][0]['tokens'].pop();plan.pop('plan_id');plan['plan_id']=hashlib.sha256(canonical(plan)).hexdigest()
        with self.assertRaises(ValueError):feeds_from_plan(plan)
    def test_information_pool_uses_price_movement_not_update_count(self):
        def m(cid,i,moves):return {'raw':{'conditionId':cid,'clobTokenIds':[str(i),str(i+1)],'outcomes':['Yes','No']},'metadata_version':'v','observed_utc_ns':1,'close_utc_ns':100,'active':True,'metrics':{'observed_utc_ns':1,'updates_per_s':'100','price_moves_per_s':moves,'price_amplitude':'.01','median_spread':'.01','best_depth_usd':'100','trades_per_s':'1','fee_rate':'0'}}
        markets={'a':m('a',100,'0'),'b':m('b',200,'1')};groups=[{'group_id':c,'conditions':[c],'pool':'C','relationship_verified':True} for c in markets];p=choose_plan(markets,groups,10);self.assertEqual(p['selected_conditions'],1);self.assertEqual(p['selected_groups'][0]['conditions'],['b'])
    def test_quality_keeps_missing_conditions_and_relation_denominator(self):
        planned={'a':{'boot_id':'boot','windows':[(0,100)]},'b':{'boot_id':'boot','windows':[(20,80)]}};valid={'a':{'boot_id':'boot','windows':[(0,100)]}}
        report=coverage(planned,valid,boot_id='boot',relations=[['a','b']]);self.assertEqual((report['numerator_ns'],report['denominator_ns']),(100,160));self.assertEqual(report['relations'][0]['joint_planned_ns'],100);self.assertEqual(report['relations'][0]['joint_valid_ns'],0);self.assertTrue(report['relations'][0]['plan_failed'])
        with self.assertRaises(ValueError):coverage(planned,{'a':{'boot_id':'other','windows':[(0,100)]}},boot_id='boot')
    def test_clock_unavailable_not_fake_offset(self):
        def missing(*a,**k):raise FileNotFoundError()
        v=observe_clock(runner=missing);self.assertIsNone(v['ntp_offset_ns']);self.assertIsNone(v['ntp_uncertainty_estimate_ns']);self.assertFalse(v['uncertainty_is_hard_bound'])
    def test_spot_sequence_bridge_and_gap_actual_rest(self):
        source='binance_spot';e={'e':'depthUpdate','E':1000,'s':'BTCUSDT','U':101,'u':102,'b':[['100','4']],'a':[]};snap={'lastUpdateId':100,'bids':[['100','2']],'asks':[['102','3']]}
        with self.rec() as r:
            r.receive(source,'connection_open','c',b'{}');ws(r,msg(e),'c',source);self.rest(r,'https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000',snap);ws(r,msg(dict(e,U=103,u=103,b=[['100','0']])),'c',source);ws(r,msg(dict(e,U=105,u=105)),'c',source)
        rb=ExternalRebuilder();data=self.records()
        for h,p in data[:-1]:rb.apply(h,p)
        b=rb.books[(source,'BTCUSDT')];self.assertEqual(b.state,'SEQUENCE_VALID_KNOWN_DEPTH_ONLY');self.assertEqual(b.last,103);self.assertEqual(b.bids,{})
        rb.apply(*data[-1]);self.assertEqual(b.state,'POLLUTED');self.assertFalse(rb.summary()['complete_exchange_depth_proven'])
    def test_futures_pu_and_venue_identity(self):
        source='binance_futures_public';e={'e':'depthUpdate','E':1000,'T':999,'s':'ETHUSDT','U':99,'u':102,'pu':98,'st':1,'b':[['100','4']],'a':[]};snap={'lastUpdateId':100,'bids':[['100','2']],'asks':[['102','3']]}
        with self.rec() as r:
            r.receive(source,'connection_open','c',b'{}');ws(r,msg(e),'c',source);self.rest(r,'https://fapi.binance.com/fapi/v1/depth?symbol=ETHUSDT&limit=1000',snap);ws(r,msg(dict(e,U=103,u=104,pu=101)),'c',source)
        rb=ExternalRebuilder();data=self.records()
        for h,p in data[:-1]:rb.apply(h,p)
        b=rb.books[(source,'ETHUSDT')];self.assertEqual(b.state,'SEQUENCE_VALID_KNOWN_DEPTH_ONLY');rb.apply(*data[-1]);self.assertEqual(b.state,'POLLUTED')

if __name__=='__main__':unittest.main()
