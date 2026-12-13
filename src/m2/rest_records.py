"""L1 joins recorded public REST request, complete body and response metadata.
No inference from payload alone. Bounded incomplete requests are diagnosed.
"""
from dataclasses import dataclass
import json
from .rest import validate_public_url

@dataclass(frozen=True)
class RestObservation:
    header:dict
    url:str
    status:int
    raw:bytes
    metadata_seq:int
    request_seq:int

class RestJoin:
    def __init__(self,max_pending=64,max_bytes=32*1024**2):
        self.pending={};self.bytes=0;self.max_pending=max_pending;self.max_bytes=max_bytes;self.session=None;self.errors=0
    def _remove(self,key):
        row=self.pending.pop(key,None)
        if row and 'raw' in row:self.bytes-=len(row['raw'])
        return row
    def reset(self):
        self.errors+=len(self.pending);self.pending.clear();self.bytes=0
    def consume(self,h,p):
        if h['session_id']!=self.session:self.reset();self.session=h['session_id']
        kind=h['stream_type'];key=(h['source'],h['connection_id'])
        if kind not in ('rest_request','rest_response','rest_response_metadata','rest_partial_response','gap','disconnect'):return None
        if kind in ('gap','disconnect','rest_partial_response'):
            self._remove(key);return None
        try:
            if kind=='rest_request':
                if key in self.pending:self._remove(key);self.errors+=1
                if len(self.pending)>=self.max_pending:self.errors+=1;return None
                obj=json.loads(p);validate_public_url(obj['url'])
                if obj.get('method')!='GET':raise ValueError('not GET')
                self.pending[key]={'url':obj['url'],'request_seq':h['record_seq']};return None
            row=self.pending.get(key)
            if row is None:raise ValueError('missing REST request')
            if kind=='rest_response':
                if 'raw' in row or self.bytes+len(p)>self.max_bytes:raise ValueError('REST pending limit or duplicate')
                row.update(raw=p,header=dict(h));self.bytes+=len(p);return None
            obj=json.loads(p);row=self._remove(key)
            if 'raw' not in row or obj.get('response_record_seq')!=row['header']['record_seq'] or obj.get('body_complete') is not True or not isinstance(obj.get('status'),int):
                raise ValueError('REST response metadata mismatch')
            return RestObservation(row['header'],row['url'],obj['status'],row['raw'],h['record_seq'],row['request_seq'])
        except (ValueError,TypeError,KeyError):
            self._remove(key);self.errors+=1;return None
