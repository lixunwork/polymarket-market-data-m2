"""Conservative L1 reconstruction candidate. No strict research admission yet."""
from __future__ import annotations
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import copy, time
import json
import hashlib
import urllib.parse
from .rest_records import RestJoin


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
    interval_id: str|None=None  # admission policy denies unsequenced sources
    candidate_interval_id: str|None=None
    connection: tuple|None=None
    exchange_timestamp_ms: int|None=None
    reason: str='no snapshot'
    last_record_seq: int|None=None
    condition_id: str|None=None
    state_hash: str|None=None
    disputed_ms: int|None=None
    def best(self):
        return max(self.bids,default=None), min(self.asks,default=None)
    def invalidate(self,reason,state='POLLUTED'):
        self.state=state; self.interval_id=None; self.candidate_interval_id=None; self.reason=reason


class Rebuilder:
    def __init__(self, token_outcomes, *, managed=False):
        self.managed=managed
        if (not token_outcomes and not managed) or any(not isinstance(k,str) or not k or not isinstance(v,str) or not v for k,v in token_outcomes.items()):
            raise ValueError('fixed token/outcome mapping required')
        self.books={k:Book(k,v) for k,v in token_outcomes.items()}
        self.fixed_conditions={}; self.subscriptions={}; self.last_check=None
        self.session=None; self.last_seq=0; self.frames={}; self.rest=RestJoin()
        self.counters={'raw_ws_messages':0,'applied_book_events':0,'rejected_messages':0,'standalone_same_ms':0,'standalone_same_ms_different':0,'best_unaligned':0,'best_empty_side':0,'best_compared':0,'best_mismatched':0,'full_depth_compared':0,'full_depth_mismatched':0,'recorded_depth_aligned':0,'recorded_depth_unaligned':0,'recorded_depth_matched':0}

    def invalidate(self,reason,state='POLLUTED',conn=None):
        for b in self.books.values():
            if conn is None or b.connection==conn or b.connection is None: b.invalidate(reason,state)

    def apply(self,h,payload,request=None):
        self.parse_ns=0
        session=h['session_id']; seq=h['record_seq']; conn=(session,h['connection_id'])
        if self.session!=session:
            self.invalidate('session changed','DISCONNECTED'); self.session=session; self.last_seq=0; self.frames={}; self.subscriptions.clear()
        if seq!=self.last_seq+1:
            self.invalidate('local record sequence gap')
        self.last_seq=seq
        self.last_check=None
        self.last_error=None
        self.conflicts=[]
        self.parents={}
        self.events=None
        self.quote_trace={}  # Per-frame diagnostics only, never part of admission.
        observation=self.rest.consume(h,payload)
        if observation is not None and h['source']=='polymarket': self.last_check=self.compare_recorded_depth(observation)
        if h['source']!='polymarket': return
        if h['stream_type'] in ('disconnect','gap','connection_open','subscription_attempt','unsubscribe_attempt'):
            action=h['stream_type']
            if action in ('subscription_attempt','unsubscribe_attempt'):
                data=request if request is not None else json.loads(payload)
                ids=set(data['assets_ids'])
                if action=='subscription_attempt' and data.get('operation')!='subscribe':
                    self.invalidate(action,'DISCONNECTED',conn)
                    self.subscriptions[conn]=ids
                else:
                    for t in ids:
                        b=self.books.get(t)
                        if b and b.connection==conn:b.invalidate(action,'DISCONNECTED')
                    current=self.subscriptions.setdefault(conn,set())
                    if action=='unsubscribe_attempt':current.difference_update(ids)
                    else:current.update(ids)
            else:self.invalidate(action,'DISCONNECTED',conn)
            if h['stream_type']=='disconnect':
                self.frames.pop(conn,None);self.subscriptions.pop(conn,None)
            return
        if h['stream_type']!='ws_message': return  # REST only used as comparison; never replaces a live book
        self.counters['raw_ws_messages']+=1
        if self.managed and conn not in self.subscriptions:
            self.last_error='no current subscription'
            self.counters['rejected_messages']+=1
            self.invalidate(self.last_error,conn=conn)
            return False
        fseq=h.get('frame_seq')
        if fseq!=self.frames.get(conn,0)+1:
            self.invalidate('local frame sequence gap',conn=conn)
        self.frames[conn]=fseq
        if payload in (b'PONG',b'PING'): return
        staged={}; best_checks={}; applied=0; affected=set(); scoped=False
        def get(token):
            if token not in self.books: raise ValueError('unexpected token')
            if conn in self.subscriptions and token not in self.subscriptions[conn]: raise ValueError('unsubscribed token')
            if token not in staged:
                old=self.books[token]
                self.parents[token]=old
                staged[token]=copy.copy(old)
                # Ladders remain immutable until the sole permitted mutation.
            return staged[token]
        def check_book(b):
            bid,ask=b.best()
            if bid is not None and ask is not None and bid>=ask: raise ValueError('crossed/locked reconstructed book')
            return bid,ask
        try:
            tick=time.monotonic_ns()
            try: obj=json.loads(payload,parse_float=Decimal)
            finally: self.parse_ns=time.monotonic_ns()-tick
            events=obj if isinstance(obj,list) else [obj]
            self.events=events
            if not events: raise ValueError('empty frame')
            mutations=[]
            for e in events:
                if e['event_type']=='price_change':
                    if not e['price_changes']:raise ValueError('empty changes')
                    mutations.extend(c['asset_id'] for c in e['price_changes'])
                    affected.update(c['asset_id'] for c in e['price_changes'])
                elif e['event_type']=='market_resolved':affected.update(e.get('assets_ids',[]))
                elif e['event_type']!='new_market': affected.add(e['asset_id'])
                if e['event_type']=='book': mutations.append(e['asset_id'])
            scoped=bool(affected) and affected<=self.books.keys()
            if len(mutations)!=len(set(mutations)):
                raise ValueError('ambiguous repeated token in batch')
            for e in events:
                et=e['event_type']
                ids=[c['asset_id'] for c in e['price_changes']] if et=='price_change' else [e.get('asset_id')]
                for token in ids:
                    if token in self.fixed_conditions and e.get('market')!=self.fixed_conditions[token]:raise ValueError('fixed condition mismatch')
                if et=='book':
                    b=get(e['asset_id']); ts=event_time(e['timestamp'])
                    if b.disputed_ms is not None and ts<=b.disputed_ms:
                        raise ValueError('snapshot must advance beyond disputed timestamp')
                    if b.connection==conn and b.exchange_timestamp_ms is not None and ts<b.exchange_timestamp_ms: raise ValueError('stale WS snapshot')
                    incoming=(levels(e['bids']), levels(e['asks']))
                    if (b.state=='SYNCING' and b.connection==conn and b.condition_id==e.get('market')
                            and ts==b.exchange_timestamp_ms and b.state_hash and b.state_hash==e.get('hash')):
                        self.compare_levels(b, incoming, 'ws', seq)
                    b.bids,b.asks=incoming
                    check_book(b)
                    if b.condition_id and b.condition_id!=e.get('market'):raise ValueError('condition remap')
                    b.condition_id=e.get('market'); b.state_hash=e.get('hash')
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
                        if side=='BUY': d=b.bids=b.bids.copy()
                        else: d=b.asks=b.asks.copy()
                        if q: d[p]=q
                        else: d.pop(p,None)
                        if e.get('market') is not None and b.condition_id is not None and e['market']!=b.condition_id: raise ValueError('condition identity changed')
                        b.exchange_timestamp_ms=ts; b.last_record_seq=seq; b.state_hash=c.get('hash')
                        if 'best_bid' in c and 'best_ask' in c:
                            best_checks[b.token]=(number(c['best_bid'],price=True),number(c['best_ask'],price=True))
                        else: best_checks.pop(b.token,None)
                    applied+=1
                elif et=='best_bid_ask':
                    b=get(e['asset_id']); ts=event_time(e['timestamp'])
                    quote=(number(e['best_bid'],price=True),number(e['best_ask'],price=True))
                    if b.state=='SYNCING' and b.connection==conn and ts==b.exchange_timestamp_ms:
                        # Different depth mutations can share a millisecond. Without a
                        # matching hash the standalone ticker is diagnostic only.
                        self.counters['standalone_same_ms']+=1
                        if quote!=b.best():self.counters['standalone_same_ms_different']+=1
                    self.counters['best_unaligned']+=1
                elif et in ('last_trade_price','tick_size_change','new_market','market_resolved'):
                    if et=='market_resolved' and e.get('assets_ids'):
                        for token in e['assets_ids']:
                            if token in self.books:get(token).invalidate(et)
                    elif et in ('tick_size_change','market_resolved'):
                        token=e.get('asset_id')
                        if token in self.books: get(token).invalidate(et)
                        else: raise ValueError('parameter/lifecycle change without known token')
                else: raise ValueError('unknown event type')
            if self.conflicts: raise ValueError('same-marker full-depth mismatch')
            tops={b.token:check_book(b) for b in staged.values() if b.state=='SYNCING'}
            mismatch=False
            for token,expected in best_checks.items():
                if staged[token].state!='SYNCING': continue
                actual=tops[token]
                if None in actual and all(x==y or (x is None and y==i) for i,(x,y) in enumerate(zip(actual,expected))):
                    # Empty side 0/1 indicators are not actual quotes. Never credit these.
                    self.quote_trace[token]=('empty_side', actual, expected)
                    self.counters['best_empty_side']+=1
                    continue
                self.counters['best_compared']+=1
                self.quote_trace[token]=('match' if actual==expected else 'mismatch',actual,expected)
                if actual!=expected:
                    self.counters['best_mismatched']+=1
                    mismatch=True
            if mismatch:raise ValueError('best quote mismatch')
        except (ValueError,TypeError,KeyError,InvalidOperation) as e:
            self.counters['rejected_messages']+=1
            self.last_error=str(e)
            if scoped:
                for token in affected:
                    b=self.books[token]
                    if b.connection in (None,conn):b.invalidate(f'atomic frame rejected: {e}')
            else:self.invalidate(f'atomic frame rejected: {e}',conn=conn)
            return False
        self.books.update(staged); self.counters['applied_book_events']+=applied
        return True

    def compare_levels(self,b,incoming,origin,seq):
        old=(b.bids,b.asks)
        equal=old==incoming
        if origin=='ws':
            k='ws_same_marker_match' if equal else 'ws_same_marker_conflict'
            self.counters[k]=self.counters.get(k,0)+1
        if equal:return
        # The staged copy is discarded on rejection. Keep the fence on
        # the real book across retries, reconnects and checkpoint restore.
        self.books[b.token].disputed_ms=b.exchange_timestamp_ms
        change=[]
        for side,(before,after) in enumerate(zip(old,incoming)):
            for price in sorted(before.keys() | after.keys()):
                a,z=before.get(price,0),after.get(price,0)
                if a!=z: change.append([str(side),str(price),str(a),str(z)])
        self.conflicts.append(dict(origin=origin,seq=seq,prior=b.last_record_seq,token=b.token,
            conn=b.connection[1],market=b.condition_id,ts=b.exchange_timestamp_ms,hash=b.state_hash,
            best_same=b.best()==(max(incoming[0],default=None),min(incoming[1],default=None)),change=change))

    def compare_recorded_depth(self,obs):
        """Compare all levels only with exact observed identity/hash/time correlation.
        REST never overwrites live state. Even exact matches are point evidence,
        not upstream continuity proof. Strict VALID remains blocked.
        """
        u=urllib.parse.urlsplit(obs.url)
        if u.hostname!='clob.polymarket.com' or u.path!='/book':return None
        try:
            if obs.status!=200:raise ValueError('non-success REST response')
            tokens=urllib.parse.parse_qs(u.query).get('token_id',[])
            if len(tokens)!=1:raise ValueError('ambiguous request token')
            ref=json.loads(obs.raw,parse_float=Decimal); token=tokens[0]
            b=self.books[token]
            if b.state!='SYNCING' or not b.condition_id or not b.state_hash or ref['asset_id']!=token or ref['market']!=b.condition_id or ref['hash']!=b.state_hash or event_time(ref['timestamp'])!=b.exchange_timestamp_ms:
                raise ValueError('no exact observed correlation')
            bid,ask=levels(ref['bids']),levels(ref['asks'])
        except (KeyError,ValueError,TypeError,InvalidOperation):
            self.counters['recorded_depth_unaligned']+=1;return {'status':'UNALIGNED','strict_valid':False}
        self.counters['recorded_depth_aligned']+=1
        self.counters['full_depth_compared']+=1
        equal=(b.bids==bid and b.asks==ask)
        if not equal:
            self.compare_levels(b,(bid,ask),'rest',obs.header['record_seq'])
            self.counters['full_depth_mismatched']+=1;b.invalidate('same observed identity/hash/time but full-depth mismatch')
        else:self.counters['recorded_depth_matched']+=1
        return {'token':token,'status':'MATCHED_POINT_UNPROVEN_CONTINUITY' if equal else 'MISMATCH','strict_valid':False,'rest_record_seq':obs.header['record_seq'],'book_record_seq':b.last_record_seq}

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
                'strict_valid_note':'BLOCKED: no verifiable Polymarket upstream sequence',
                'books':{k:{'outcome':b.outcome,'state':b.state,'interval_id':b.interval_id,'candidate_interval_id':b.candidate_interval_id,
                            'bids':{str(p):str(q) for p,q in b.bids.items()},'asks':{str(p):str(q) for p,q in b.asks.items()},'reason':b.reason} for k,b in self.books.items()}}
