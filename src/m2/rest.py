"""One read-only, allowlisted REST request. No auth, inherited network route, no redirect."""
from __future__ import annotations
import json
import http.client
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from .recorder import RecordingStopped

HOSTS={
 'gamma-api.polymarket.com': ('polymarket',{'/markets/keyset','/events/keyset'}),
 'clob.polymarket.com': ('polymarket',{'/book','/fee-rate','/tick-size','/neg-risk'}),
 'api.binance.com': ('binance_spot',{'/api/v3/depth','/api/v3/time','/api/v3/exchangeInfo'}),
 'fapi.binance.com': ('binance_futures_public',{'/fapi/v1/depth','/fapi/v1/time','/fapi/v1/exchangeInfo'}),
}

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs): return None


def validate_public_url(url):
    u=urllib.parse.urlsplit(url)
    if u.scheme!='https' or u.hostname not in HOSTS or u.username or u.password or u.fragment or u.port not in (None,443) or u.path not in HOSTS[u.hostname][1]:
        raise ValueError('only approved public GET endpoints')
    # Reject credential-like fields before logging any URL; only public filters.
    allowed={'limit','cursor','after_cursor','token_id','symbol','symbols','active','closed','archived','event_id','slug','condition_id','protocol_version','version','tag_id','order','ascending','offset'}
    if any(k not in allowed for k,v in urllib.parse.parse_qsl(u.query,keep_blank_values=True)):
        raise ValueError('unapproved public query field')
    return u


def capture_rest_once(rec,url,*,timeout=5.0,opener=None,include_body=False):
    u=validate_public_url(url)
    if not 0<timeout<=10: raise ValueError('probe timeout out of bounds')
    source=HOSTS[u.hostname][0]; conn=uuid.uuid4().hex
    if opener is None:
        opener=urllib.request.build_opener(NoRedirect()).open
    def ctl(kind,data): return rec.receive(source,kind,conn,json.dumps(data,separators=(',',':')).encode())
    ctl('rest_request',{'url':url,'method':'GET','route':'system environment','accept_encoding':'identity'})
    request=urllib.request.Request(url,method='GET',headers={'Accept-Encoding':'identity','Accept':'application/json','User-Agent':'M2-isolated-probe/0.1'})
    status=None
    try:
        try: response=opener(request,timeout=timeout)
        except urllib.error.HTTPError as e: response=e  # persist error bodies too; never follow redirects
        with response as f:
            status=int(f.status)
            all_headers=dict(f.headers.items())
            # Keep relevant public response metadata; never persist cookies or authorization headers.
            headers={k:v for k,v in all_headers.items() if k.lower() in ('date','age','content-type','content-encoding','content-length','transfer-encoding','retry-after','last-modified','x-cache','cf-cache-status','x-mbx-used-weight-1m')}
            declared=next((v for k,v in headers.items() if k.lower()=='content-length'),None)
            transfer=next((v for k,v in headers.items() if k.lower()=='transfer-encoding'),'')
            try:
                raw=f.read(rec.max_payload+1)
            except http.client.IncompleteRead as e:
                if e.partial and len(e.partial)<=rec.max_payload:
                    rec.receive(source,'rest_partial_response',conn,e.partial)
                ctl('gap',{'reason':'REST_TRUNCATED_BODY','status':status,'expected_remaining':e.expected,'upstream_body_unknown':True})
                return {'source':source,'url':url,'ok':False,'status':status,'reason':'truncated body'}
            received=(time.time_ns(),time.monotonic_ns())
        if len(raw)>rec.max_payload:
            ctl('gap',{'reason':'REST_RESPONSE_EXCEEDS_CONFIGURED_MAX_PAYLOAD','status':status,'captured_prefix_not_admitted':True})
            rec.fail('REST response exceeds configured message limit; incomplete body')
            return {'source':source,'url':url,'ok':False,'status':status,'reason':'oversized body; not silently truncated'}
        if declared is not None and not transfer and len(raw)!=int(declared):
            rec.receive(source,'rest_partial_response',conn,raw,received=received)
            ctl('gap',{'reason':'REST_CONTENT_LENGTH_MISMATCH','status':status,'expected_bytes':int(declared),'observed_bytes':len(raw),'upstream_body_unknown':True})
            return {'source':source,'url':url,'ok':False,'status':status,'reason':'content length mismatch'}
        seq=rec.receive(source,'rest_response',conn,raw,received=received)
        ctl('rest_response_metadata',{'response_record_seq':seq,'status':status,'headers':headers,'body_complete':True})
        return {'source':source,'url':url,'status':status,'ok':200<=status<300,'bytes':len(raw),**({'body':raw,'observed_ns':received[0],'response_seq':seq} if include_body else {})}
    except RecordingStopped:
        raise
    except Exception as e:
        ctl('gap',{'reason':type(e).__name__,'status':status,'upstream_body_unknown':True,'detail':str(e)})
        return {'source':source,'url':url,'status':status,'ok':False,'reason':f'{type(e).__name__}: {e}'}
