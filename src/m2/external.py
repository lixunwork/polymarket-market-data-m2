"""Binance external event semantics and bounded local depth reconstruction.
No external exchange timestamp is replaced by local receive time. The known
snapshot depth and public diff stream do not certify every exchange order.
"""
from decimal import Decimal,InvalidOperation
import json
from urllib.parse import urlsplit,parse_qs
from .rest_records import RestJoin

SOURCES={'binance_spot','binance_futures_public','binance_futures_market'}
SYMBOLS={'BTCUSDT','ETHUSDT'}

def decode_external(h,p):
    if h['source'] not in SOURCES or h['stream_type']!='ws_message':return None
    obj=json.loads(p);data=obj.get('data',obj);kind=data.get('e')
    if kind is None and all(x in data for x in ('b','B','a','A','u','s')):kind='bookTicker'
    symbol=data.get('s')
    if symbol not in SYMBOLS or kind not in ('trade','aggTrade','bookTicker','depthUpdate'):raise ValueError('unsupported event or symbol')
    if h['source'].startswith('binance_futures') and data.get('st',1)!=1:raise ValueError('not USD-M venue')
    for key in ('E','T'):
        if key in data and (type(data[key]) is not int or data[key]<0):raise ValueError('invalid exchange timestamp')
    return {'source':h['source'],'symbol':symbol,'event_type':kind,'exchange_event_ms':data.get('E'),'exchange_transaction_ms':data.get('T'),'recv_utc_ns':h['recv_utc_ns'],'recv_mono_ns':h['recv_mono_ns'],'boot_id':h['boot_id'],'session_id':h['session_id'],'record_seq':h['record_seq'],'raw':data}

def levels(rows,*,updates=False):
    if not isinstance(rows,list):raise ValueError('missing depth side')
    d={}
    for x in rows:
        if not isinstance(x,list) or len(x)!=2 or not all(isinstance(y,str) for y in x):raise ValueError('invalid depth row')
        p,q=map(Decimal,x)
        if not p.is_finite() or not q.is_finite() or p<=0 or q<0 or p in d:raise ValueError('invalid price/size or duplicate')
        if updates or q:d[p]=q
    return d

def sequence(x):
    if type(x) is not int or x<0:raise ValueError('invalid update ID')
    return x

class DepthBook:
    def __init__(self,source,symbol,max_events=1000,max_bytes=16*1024**2,max_levels=20000):
        self.source=source;self.symbol=symbol;self.futures=source=='binance_futures_public';self.max_events=max_events;self.max_bytes=max_bytes;self.max_levels=max_levels
        self.reset('UNINITIALIZED')
    def reset(self,state='DISCONNECTED'):
        self.state=state;self.bids={};self.asks={};self.pending=[];self.pending_bytes=0;self.last=None;self.bridged=False
    def _apply(self,data):
        U,u=sequence(data['U']),sequence(data['u'])
        if U>u:raise ValueError('reversed sequence range')
        if self.futures and self.bridged:
            if u<=self.last:return
            if sequence(data['pu'])!=self.last:raise ValueError('futures pu mismatch')
        elif self.futures:
            if u<self.last:return
            if not U<=self.last<=u:raise ValueError('futures snapshot bridge missing')
        else:
            if u<=self.last:return
            if not U<=self.last+1<=u:raise ValueError('spot snapshot/delta sequence gap')
        a,b=dict(self.asks),dict(self.bids)
        for target,delta in ((b,levels(data['b'],updates=True)),(a,levels(data['a'],updates=True))):
            for p,q in delta.items():
                if q:target[p]=q
                else:target.pop(p,None)
        if len(a)+len(b)>self.max_levels or (a and b and max(b)>=min(a)):raise ValueError('depth limit/crossed book')
        self.asks,self.bids=a,b;self.last=u;self.bridged=True;self.state='SEQUENCE_VALID_KNOWN_DEPTH_ONLY'
    def delta(self,data,raw_bytes):
        try:
            if data['s']!=self.symbol:raise ValueError('symbol mismatch')
            if self.state=='POLLUTED':return False
            if self.last is None:
                if len(self.pending)>=self.max_events or self.pending_bytes+raw_bytes>self.max_bytes:raise ValueError('snapshot bridge buffer limit')
                self.pending.append(data);self.pending_bytes+=raw_bytes;self.state='SYNCING';return True
            self._apply(data);return True
        except (ValueError,TypeError,KeyError,InvalidOperation):self.reset('POLLUTED');return False
    def snapshot(self,data):
        # Never replace already bridged depth with an unrelated later REST sample.
        if self.bridged or self.state=='POLLUTED':return False
        try:
            self.last=sequence(data['lastUpdateId']);self.bids=levels(data['bids']);self.asks=levels(data['asks'])
            if len(self.bids)+len(self.asks)>self.max_levels or (self.bids and self.asks and max(self.bids)>=min(self.asks)):raise ValueError('invalid snapshot')
            self.state='SYNCING';pending=self.pending;self.pending=[];self.pending_bytes=0
            for row in pending:self._apply(row)
            return True
        except (ValueError,TypeError,KeyError,InvalidOperation):self.reset('POLLUTED');return False

class ExternalRebuilder:
    def __init__(self):
        self.books={(s,sym):DepthBook(s,sym) for s in ('binance_spot','binance_futures_public') for sym in sorted(SYMBOLS)}
        self.join=RestJoin();self.session=None;self.last_seq=0;self.connections={};self.frames={};self.counters={'decoded':0,'rejected':0,'missing_event_timestamp':0,'snapshot_applied':0,'snapshot_unaligned':0}
    def apply(self,h,p):
        session=h['session_id'];source=h['source'];kind=h['stream_type'];seq=h['record_seq']
        if session!=self.session or seq!=self.last_seq+1:
            for book in self.books.values():book.reset()
            self.connections.clear();self.frames.clear();self.join.reset();self.session=session
        self.last_seq=seq;ob=self.join.consume(h,p)
        if source not in SOURCES:return None
        if kind in ('connection_open','disconnect','gap'):
            # REST gaps do not identify a WS connection. Conservatively invalidate source depth.
            for k,book in self.books.items():
                if k[0]==source:book.reset('SYNCING' if kind=='connection_open' else 'DISCONNECTED')
            if kind=='connection_open':self.connections[source]=(h['connection_id'],seq);self.frames[source]=0
            else:self.connections.pop(source,None);self.frames.pop(source,None)
            return None
        if ob is not None:
            u=urlsplit(ob.url)
            if u.path in ('/api/v3/depth','/fapi/v1/depth'):
                syms=parse_qs(u.query).get('symbol',[]);conn=self.connections.get(source)
                try:
                    if ob.status!=200 or len(syms)!=1 or not conn or ob.request_seq<conn[1]:raise ValueError('snapshot not within current connection')
                    book=self.books[(source,syms[0])]
                    if book.snapshot(json.loads(ob.raw)):self.counters['snapshot_applied']+=1
                    else:self.counters['snapshot_unaligned']+=1
                except (KeyError,TypeError,ValueError):self.counters['snapshot_unaligned']+=1
        if kind!='ws_message':return None
        try:
            conn=self.connections.get(source)
            if not conn or conn[0]!=h['connection_id'] or h['frame_seq']!=self.frames.get(source,0)+1:raise ValueError('connection/frame discontinuity')
            self.frames[source]=h['frame_seq'];event=decode_external(h,p);self.counters['decoded']+=1
            if event['exchange_event_ms'] is None:self.counters['missing_event_timestamp']+=1
            if event['event_type']=='depthUpdate' and (source,event['symbol']) in self.books:
                if not self.books[(source,event['symbol'])].delta(event['raw'],len(p)):self.counters['rejected']+=1
            return event
        except (ValueError,KeyError,TypeError,InvalidOperation):
            for k,book in self.books.items():
                if k[0]==source:book.reset('POLLUTED')
            self.counters['rejected']+=1;return None
    def summary(self):
        return {'counters':self.counters,'depth':{f'{s}/{sym}':{'state':b.state,'update_id':b.last,'known_bid_levels':len(b.bids),'known_ask_levels':len(b.asks)} for (s,sym),b in self.books.items()},'complete_exchange_depth_proven':False,'settlement_reference_proven':False}
