"""Conservative L1 reconstruction candidate. No strict research admission yet."""
from __future__ import annotations
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import copy
import json
import time
import hashlib


def number(x, *, price=False):
    if isinstance(x,bool) or not isinstance(x,(str,int,Decimal)):
        raise ValueError('not an exact decimal')
    d=Decimal(x)
    if not d.is_finite() or d<0 or (price and d>1): raise ValueError('bad decimal')
    return d


def levels(rows):
    if not isinstance(rows,list): raise ValueError('missing/incomplete snapshot side')
    result={}
    for r in rows:
        p,q=number(r['price'],price=True),number(r['size'])
        if p in result: raise ValueError('duplicate price')
        if q: result[p]=q
    return result


def event_time(x):
    if isinstance(x,bool) or not isinstance(x,(int,str)) or not str(x).isdigit(): raise ValueError('missing exchange timestamp (ms)')
    return int(x)


@dataclass
class Book:
    token: str
    outcome: str
    bids: dict = field(default_factory=dict)
    asks: dict = field(default_factory=dict)
    state: str='UNINITIALIZED'
    interval_id: str|None=None  # reserved for strict validity; always None in prototype
    candidate_interval_id: str|None=None
    connection: tuple|None=None
    exchange_timestamp_ms: int|None=None
    reason: str='no snapshot'
    last_record_seq: int|None=None
    def best(self):
        return max(self.bids,default=None), min(self.asks,default=None)
    def invalidate(self,reason,state='POLLUTED'):
        self.state=state; self.interval_id=None; self.candidate_interval_id=None; self.reason=reason


class Rebuilder:
    def __init__(self, token_outcomes):
        if not token_outcomes or any(not isinstance(k,str) or not k or not isinstance(v,str) or not v for k,v in token_outcomes.items()):
            raise ValueError('fixed token/outcome mapping required')
        self.books={k:Book(k,v) for k,v in token_outcomes.items()}
        self.session=None; self.last_seq=0; self.frames={}
        self.counters={'raw_ws_messages':0,'applied_book_events':0,'rejected_messages':0,'best_compared':0,'best_mismatched':0,'full_depth_compared':0,'full_depth_mismatched':0}

    def invalidate(self,reason,state='POLLUTED',conn=None):
        for b in self.books.values():
            if conn is None or b.connection==conn or b.connection is None: b.invalidate(reason,state)

    def apply(self,h,payload):
        session=h['session_id']; seq=h['record_seq']; conn=(session,h['connection_id'])
        if self.session!=session:
            self.invalidate('session changed','DISCONNECTED'); self.session=session; self.last_seq=0; self.frames={}
        if seq!=self.last_seq+1:
            self.invalidate('local record sequence gap')
        self.last_seq=seq
        if h['source']!='polymarket': return
        if h['stream_type'] in ('disconnect','gap','connection_open','subscription_attempt','unsubscribe_attempt'):
            self.invalidate(h['stream_type'],'DISCONNECTED',conn); return
        if h['stream_type']!='ws_message': return  # REST only used as comparison; never replaces a live book
        self.counters['raw_ws_messages']+=1
        fseq=h.get('frame_seq')
        if fseq!=self.frames.get(conn,0)+1:
            self.invalidate('local frame sequence gap',conn=conn)
        self.frames[conn]=fseq
        if payload in (b'PONG',b'PING'): return
        staged={}; best_checks={}; applied=0
        def get(token):
            if token not in self.books: raise ValueError('unexpected token')
            if token not in staged: staged[token]=copy.deepcopy(self.books[token])
            return staged[token]
        def check_book(b):
            bid,ask=b.best()
            if bid is not None and ask is not None and bid>=ask: raise ValueError('crossed/locked reconstructed book')
        try:
            obj=json.loads(payload,parse_float=Decimal)
            events=obj if isinstance(obj,list) else [obj]
            for e in events:
                et=e['event_type']
                if et=='book':
                    b=get(e['asset_id']); ts=event_time(e['timestamp'])
                    if b.connection==conn and b.exchange_timestamp_ms is not None and ts<b.exchange_timestamp_ms: raise ValueError('stale WS snapshot')
                    b.bids=levels(e['bids']); b.asks=levels(e['asks']); check_book(b)
                    if b.state!='SYNCING' or b.connection!=conn:
                        b.candidate_interval_id=hashlib.sha256(json.dumps([session,h['connection_id'],seq,b.token],separators=(',',':')).encode()).hexdigest()
                    b.state='SYNCING'; b.connection=conn; b.exchange_timestamp_ms=ts; b.last_record_seq=seq
                    b.reason='local reconstruction candidate; upstream completeness and full-depth correlation unproven'
                    best_checks.pop(b.token,None); applied+=1
                elif et=='price_change':
                    ts=event_time(e['timestamp']); changes=e['price_changes']
                    if not isinstance(changes,list): raise ValueError('invalid changes')
                    for c in changes:
                        b=get(c['asset_id']); p,q=number(c['price'],price=True),number(c['size'])
                        side=c['side']
                        if side not in ('BUY','SELL'): raise ValueError('invalid side')
                        if b.state!='SYNCING' or b.connection!=conn: raise ValueError('delta without current snapshot')
                        if ts<b.exchange_timestamp_ms: raise ValueError('stale delta')
                        d=b.bids if side=='BUY' else b.asks
                        if q: d[p]=q
                        else: d.pop(p,None)
                        b.exchange_timestamp_ms=ts; b.last_record_seq=seq
                        if 'best_bid' in c and 'best_ask' in c:
                            best_checks[b.token]=(number(c['best_bid'],price=True),number(c['best_ask'],price=True))
                        else: best_checks.pop(b.token,None)
                    applied+=1
                elif et=='best_bid_ask':
                    b=get(e['asset_id']); ts=event_time(e['timestamp'])
                    if b.state=='SYNCING' and b.connection==conn and ts>=b.exchange_timestamp_ms:
                        best_checks[b.token]=(number(e['best_bid'],price=True),number(e['best_ask'],price=True))
                elif et in ('last_trade_price','tick_size_change','new_market','market_resolved'):
                    # Raw event stays in L0. Parameter/version application pending.
                    if et in ('tick_size_change','market_resolved'):
                        token=e.get('asset_id')
                        if token in self.books: get(token).invalidate(et)
                        else: raise ValueError('parameter/lifecycle change without known token')
                else: raise ValueError('unknown event type')
            for b in staged.values():
                if b.state=='SYNCING': check_book(b)
            for token,expected in best_checks.items():
                if staged[token].state!='SYNCING': continue
                self.counters['best_compared']+=1
                if staged[token].best()!=expected:
                    self.counters['best_mismatched']+=1
                    raise ValueError('best quote mismatch')
        except (ValueError,TypeError,KeyError,InvalidOperation) as e:
            self.counters['rejected_messages']+=1
            self.invalidate(f'atomic frame rejected: {e}',conn=conn)
            return False
        self.books.update(staged); self.counters['applied_book_events']+=applied
        return True

    def compare_depth(self,token,reference,*,comparable=False):
        """Diagnostics only. Caller cannot grant strict validity. No verified REST/WS watermark yet."""
        b=self.books[token]
        equal=(b.bids==levels(reference['bids']) and b.asks==levels(reference['asks']))
        if comparable:
            self.counters['full_depth_compared']+=1
            if not equal:
                self.counters['full_depth_mismatched']+=1; b.invalidate('full depth mismatch')
        return {'token':token,'full_depth_equal':equal,'time_correlation_asserted_by_caller':comparable,'strict_valid':False}

    def summary(self):
        return {'counters':self.counters,'strict_valid_events':0,'strict_valid_observation_time':None,
                'strict_valid_note':'not implemented; no official strict admission',
                'books':{k:{'outcome':b.outcome,'state':b.state,'interval_id':b.interval_id,'candidate_interval_id':b.candidate_interval_id,
                            'bids':{str(p):str(q) for p,q in b.bids.items()},'asks':{str(p):str(q) for p,q in b.asks.items()},'reason':b.reason} for k,b in self.books.items()}}
