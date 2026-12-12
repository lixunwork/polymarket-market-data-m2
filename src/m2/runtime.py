"""Independent multi-source session supervisor. CLI supports isolated 30s only.
Long-run service and any production network route remain explicitly unapproved.
"""
import asyncio
import json
from .feeds import supervise_feed
from .rest import capture_rest_once, validate_public_url
from .recorder import RecordingStopped
from .time_sync import observe_clock


async def run_collectors(rec, specs, stop_event, *, rest_urls=(), rest_interval=15, clock_interval=60, connector=None, rest_capture=capture_rest_once, clock_observer=observe_clock, backoff=1, plan=None):
    if not specs or len(specs)>8 or len(rest_urls)>64 or rest_interval<5 or clock_interval<10:
        raise ValueError('invalid isolated schedule bounds')
    for url in rest_urls: validate_public_url(url)
    # Separate tasks; local persistence integrity failure stops admission for all.
    def control(kind,obj):rec.receive('m2_control',kind,'runtime',json.dumps(obj,separators=(',',':')).encode())
    control('capture_plan',{'sources':[{'source':x[0],'subscription':x[2]} for x in specs],'rest_urls':list(rest_urls),'route':'explicit direct only','settlement_reference':'MISSING / provider access not verified'})
    if plan is not None:control('market_selection_plan',plan)
    async def clocks():
        while not stop_event.is_set() and not rec.stop.is_set():
            obs=await asyncio.to_thread(clock_observer)
            if not rec.stop.is_set():control('clock_observation',obs)
            try:await asyncio.wait_for(stop_event.wait(),timeout=clock_interval)
            except TimeoutError:pass
    async def rest_poll():
        disabled=set()
        while rest_urls and not stop_event.is_set() and not rec.stop.is_set():
            for url in rest_urls:
                if stop_event.is_set() or rec.stop.is_set():break
                if url in disabled:continue
                result=await asyncio.to_thread(rest_capture,rec,url)
                if result.get('status') in (401,403,429,451):
                    disabled.add(url)
                    if not rec.stop.is_set():control('source_halted',{'url':url,'reason':'access/rate limit; operator review required'})
                try:await asyncio.wait_for(stop_event.wait(),timeout=rest_interval)
                except TimeoutError:pass
            if len(disabled)==len(rest_urls):break
    async def supervise(spec):
        outcome=await supervise_feed(rec,*spec,stop_event,connector=connector,base_backoff=backoff)
        if outcome['halted'] and not rec.stop.is_set():control('source_halted',outcome)
        return outcome
    tasks=[asyncio.create_task(supervise(spec)) for spec in specs]
    side=[asyncio.create_task(clocks()),asyncio.create_task(rest_poll())]
    try:
        while not stop_event.is_set() and not rec.stop.is_set():
            for task in tasks+side:
                if task.done() and not task.cancelled() and task.exception() is not None:raise task.exception()
            if all(task.done() for task in tasks):break
            await asyncio.sleep(.05)
    except Exception as e:
        rec.fail('collector supervisor failure: '+str(e))
        raise
    finally:
        stop_event.set()
        # REST thread has a bounded timeout; await it before Recorder.close.
        results=await asyncio.gather(*(tasks+side),return_exceptions=True)
    return {'feeds':[str(x) if isinstance(x,BaseException) else x for x in results[:len(tasks)]],
            'side_errors':[str(x) for x in results[len(tasks):] if isinstance(x,BaseException)]}
