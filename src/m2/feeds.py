"""Public WS transport for bounded diagnostics and supervised sessions. Never uses trading credentials."""
from __future__ import annotations
import asyncio
import json
import time
import uuid
from .recorder import RecordingStopped

POLY='wss://ws-subscriptions-clob.polymarket.com/ws/market'
SPOT='wss://stream.binance.com:9443/stream?streams='
FUT_PUBLIC='wss://fstream.binance.com/public/stream?streams='
FUT_MARKET='wss://fstream.binance.com/market/stream?streams='
MAX_TOKENS_PER_CONNECTION=500  # provisional; actual capacity requires Sony validation


def feed_specs(tokens=()):
    if len(tokens)>MAX_TOKENS_PER_CONNECTION or len(set(tokens))!=len(tokens) or any(not isinstance(t,str) or not t.isdigit() or len(t)>80 for t in tokens): raise ValueError('invalid token IDs or provisional per-connection cap exceeded')
    symbols=('btcusdt','ethusdt')
    def streams(types): return '/'.join(f'{s}@{t}' for s in symbols for t in types)
    specs=[('binance_spot',SPOT+streams(('trade','bookTicker','depth@100ms')),None),
           ('binance_futures_public',FUT_PUBLIC+streams(('bookTicker','depth@100ms')),None),
           ('binance_futures_market',FUT_MARKET+streams(('aggTrade',)),None)]
    if tokens: specs.insert(0,('polymarket',POLY,{'assets_ids':list(tokens),'type':'market','custom_feature_enabled':True}))
    return specs


async def capture_once(rec,source,url,subscription,seconds,*,connector=None):
    if not 0<seconds<=30: raise ValueError('probe only: 0 < seconds <= 30')
    return await capture_connection(rec,source,url,subscription,seconds,connector=connector)


async def capture_connection(rec,source,url,subscription,seconds=None,*,connector=None,stop_event=None,refresh=None):
    """Single connection for the runtime supervisor, without artificial periodic reconnect.
    Inherited proxy settings, no auth, no execution at module import. A caller supplies
    a shutdown event for an indefinite connection.
    """
    if seconds is None and stop_event is None: raise ValueError('shutdown event required for continuous connection')
    if connector is None:
        from websockets.asyncio.client import connect
        connector=connect
    conn=uuid.uuid4().hex
    def control(kind,obj): rec.receive(source,kind,conn,json.dumps(obj,separators=(',',':')).encode())
    control('connection_attempt',{'url':url,'planned_assets':(subscription or {}).get('assets_ids',[])})
    reason='probe duration reached'; ok=False; opened=False; retriable=True; http_status=None
    try:
        async with asyncio.timeout(seconds):
            async with connector(url,open_timeout=min(seconds,12) if seconds is not None else 12,max_size=rec.max_payload,max_queue=4,proxy=True,close_timeout=2) as ws:
                opened=True
                control('connection_open',{'url':url})
                if subscription is not None:
                    active=set(subscription["assets_ids"])
                    b=json.dumps(subscription,separators=(',',':')).encode()
                    rec.receive(source,'subscription_attempt',conn,b)
                    await ws.send(b.decode())
                    control('subscription_sent',{'server_acknowledged':False})
                next_ping=time.monotonic()+10
                pong_deadline=None
                while True:
                    if rec.stop.is_set(): reason='recorder stopped'; retriable=False; break
                    stopping=stop_event is not None and stop_event.is_set()
                    reset=refresh(conn) if not stopping and refresh is not None else False
                    if isinstance(reset,set) and source=="polymarket":
                        ids=sorted(reset & active & set(subscription['assets_ids']))
                        if ids:
                            # Invalidate before resubscription. The next delta cannot
                            # seed a book. Only an actual fresh snapshot can.
                            for op,tag in (("unsubscribe","unsubscribe"),("subscribe","subscription")):
                                cmd={"operation":op,"assets_ids":ids}
                                control(tag+"_attempt",cmd)
                                await ws.send(json.dumps(cmd))
                                control(tag+"_sent",dict(cmd,server_acknowledged=False))
                        reset=False
                    if stopping or reset:
                        reason='operator stop' if stopping else 'request fresh snapshot'
                        retriable=not stopping
                        if source=='polymarket' and subscription and 'assets_ids' in subscription:
                            change={'assets_ids':sorted(active),'operation':'unsubscribe'}
                            control('unsubscribe_attempt',change)
                            await ws.send(json.dumps(change))
                            control('unsubscribe_sent',{'server_acknowledged':False})
                        break
                    if subscription and source=="polymarket":
                        wanted=set(subscription["assets_ids"])
                        for op,ids in (("subscribe",wanted-active),("unsubscribe",active-wanted)):
                            if not ids: continue
                            cmd={"operation":op,"assets_ids":sorted(ids)}
                            tag="subscription" if op=="subscribe" else "unsubscribe"
                            control(tag+"_attempt",cmd)
                            await ws.send(json.dumps(cmd))
                            control(tag+"_sent",dict(cmd,server_acknowledged=False))
                            if op=="subscribe": active.update(ids)
                            else: active.difference_update(ids)
                    if pong_deadline is not None and time.monotonic()>=pong_deadline: raise TimeoutError('application heartbeat not acknowledged')
                    if source=='polymarket' and time.monotonic()>=next_ping:
                        rec.receive(source,'heartbeat_attempt',conn,b'PING'); await ws.send('PING'); next_ping=time.monotonic()+10
                        if pong_deadline is None: pong_deadline=time.monotonic()+25
                    try:
                        raw=await asyncio.wait_for(ws.recv(decode=False),timeout=min(1,max(0.01,next_ping-time.monotonic())) if source=='polymarket' else 1)
                    except TimeoutError:
                        continue
                    stamp=(time.time_ns(),time.monotonic_ns())
                    rec.receive(source,'ws_message',conn,raw,is_ws=True,received=stamp); ok=True
                    if source=='polymarket' and raw==b'PONG': pong_deadline=None
    except TimeoutError as e:
        reason=str(e) or ('probe deadline before connection established' if not opened else 'probe duration reached' if ok else 'probe ended without an application message')
    except RecordingStopped:
        raise
    except Exception as e:
        reason=f'{type(e).__name__}: {e}'
        sent=getattr(e,'sent',None); received=getattr(e,'rcvd',None)
        http_status=getattr(getattr(e,'response',None),'status_code',None)
        if http_status is not None and 400<=http_status<500 or getattr(received,'code',None) in (1008,4001,4008):
            retriable=False  # authorization, policy and rate-limit failures are not bypassed
        # A WS message rejected by the transport never reached Recorder.receive.
        # Do not count it as received or claim a known missing frame count.
        if getattr(sent,'code',None)==1009 or getattr(received,'code',None)==1009 or type(e).__name__=='PayloadTooBig':
            if not rec.stop.is_set():
                control('gap',{'reason':'WS_MESSAGE_TOO_BIG','unknown_upstream_during_disconnect':True})
                rec.fail('WS transport message limit exceeded; unreceived count unknown')
            retriable=False
    finally:
        if not rec.stop.is_set(): control('disconnect',{'reason':reason,'unknown_upstream_during_disconnect':True,'http_status':http_status,'retriable':retriable})
    return {'source':source,'connection_id':conn,'connected':opened,'received_message':ok,'reason':reason,'http_status':http_status,'retriable':retriable}


async def capture_reconnecting(rec,source,url,subscription,seconds,*,connector=None,max_attempts=4,base_backoff=0.25):
    """Bounded isolation entry: exercise reconnection; no production launch allowed.

    Each attempt emits connection/subscription/disconnect records, receives a new
    connection_id, and leaves upstream gap size unknown. No reconnect after a
    recorder integrity stop. Timed attempts remain within the overall deadline.
    """
    if not 0<seconds<=30 or not 1<=max_attempts<=6 or not .01<=base_backoff<=5:
        raise ValueError('isolated reconnect bounds exceeded')
    deadline=time.monotonic()+seconds; outcomes=[]
    for i in range(max_attempts):
        remaining=deadline-time.monotonic()
        if remaining<=0 or rec.stop.is_set(): break
        result=await capture_once(rec,source,url,subscription,remaining,connector=connector)
        outcomes.append(result)
        if rec.stop.is_set() or result['reason']=='probe duration reached' or not result['retriable']: break
        if i+1<max_attempts:
            delay=min(base_backoff*2**i,5,max(0,deadline-time.monotonic()))
            if delay>0: await asyncio.sleep(delay)
    return outcomes


async def supervise_feed(rec,source,url,subscription,stop_event,*,connector=None,base_backoff=1,max_backoff=30,refresh=None):
    """Continuous supervisor. The recorder owns stop-on-integrity-failure; reconnects
    mark gaps; 4xx/policy or capacity errors halt this source. Operator controls
    the lifespan. No service is enabled by this module.
    """
    if not 0.01<=base_backoff<=max_backoff<=300: raise ValueError('invalid reconnect bounds')
    failures=0; attempts=0; last=None
    while not stop_event.is_set() and not rec.stop.is_set():
        last=await capture_connection(rec,source,url,subscription,connector=connector,stop_event=stop_event,refresh=refresh)
        attempts+=1
        if not last['retriable'] or stop_event.is_set() or rec.stop.is_set(): break
        failures=1 if last['received_message'] else min(failures+1,20)
        try: await asyncio.wait_for(stop_event.wait(),timeout=min(base_backoff*2**(failures-1),max_backoff))
        except TimeoutError: pass
    return {'source':source,'attempts':attempts,'last':last,'halted':not stop_event.is_set() and not rec.stop.is_set()}
