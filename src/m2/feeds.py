"""Bounded public WS probe, not a long-run collector. Never uses trading credentials."""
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


def feed_specs(tokens=()):
    if any(not isinstance(t,str) or not t.isdigit() for t in tokens): raise ValueError('Polymarket token IDs must be numeric strings')
    symbols=('btcusdt','ethusdt')
    def streams(types): return '/'.join(f'{s}@{t}' for s in symbols for t in types)
    specs=[('binance_spot',SPOT+streams(('trade','bookTicker','depth@100ms')),None),
           ('binance_futures_public',FUT_PUBLIC+streams(('bookTicker','depth@100ms')),None),
           ('binance_futures_market',FUT_MARKET+streams(('aggTrade',)),None)]
    if tokens: specs.insert(0,('polymarket',POLY,{'assets_ids':list(tokens),'type':'market','custom_feature_enabled':True}))
    return specs


async def capture_once(rec,source,url,subscription,seconds,*,connector=None):
    if not 0<seconds<=30: raise ValueError('probe only: 0 < seconds <= 30')
    if connector is None:
        from websockets.asyncio.client import connect
        connector=connect
    conn=uuid.uuid4().hex
    def control(kind,obj): rec.receive(source,kind,conn,json.dumps(obj,separators=(',',':')).encode())
    control('connection_attempt',{'url':url})
    reason='probe duration reached'; ok=False; opened=False
    try:
        async with asyncio.timeout(seconds):
            async with connector(url,open_timeout=min(seconds,5),max_size=1024*1024,max_queue=16,proxy=None) as ws:
                opened=True
                control('connection_open',{'url':url})
                if subscription is not None:
                    b=json.dumps(subscription,separators=(',',':')).encode()
                    rec.receive(source,'subscription_attempt',conn,b)
                    await ws.send(b.decode())
                    control('subscription_sent',{'server_acknowledged':False})
                next_ping=time.monotonic()+10
                while True:
                    if source=='polymarket' and time.monotonic()>=next_ping:
                        rec.receive(source,'heartbeat_attempt',conn,b'PING'); await ws.send('PING'); next_ping=time.monotonic()+10
                    try:
                        raw=await asyncio.wait_for(ws.recv(decode=False),timeout=max(0.01,next_ping-time.monotonic()) if source=='polymarket' else 1)
                    except TimeoutError:
                        continue
                    stamp=(time.time_ns(),time.monotonic_ns())
                    rec.receive(source,'ws_message',conn,raw,is_ws=True,received=stamp); ok=True
    except TimeoutError:
        reason=('probe deadline before connection established' if not opened else 'probe duration reached' if ok else 'probe ended without an application message')
    except RecordingStopped:
        raise
    except Exception as e:
        reason=f'{type(e).__name__}: {e}'
    finally:
        if not rec.stop.is_set(): control('disconnect',{'reason':reason,'unknown_upstream_during_disconnect':True})
    return {'source':source,'connection_id':conn,'connected':opened,'received_message':ok,'reason':reason}
