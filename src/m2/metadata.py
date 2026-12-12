"""Versioned observation semantics; no inferred effective times or cross-object regex."""
import hashlib
import json
from .storage import canonical


def token_map(market):
    tokens, outcomes=market['clobTokenIds'],market['outcomes']
    if isinstance(tokens,str): tokens=json.loads(tokens)
    if isinstance(outcomes,str): outcomes=json.loads(outcomes)
    if not isinstance(tokens,list) or not isinstance(outcomes,list) or len(tokens)!=len(outcomes) or not tokens:
        raise ValueError('incomplete token/outcome mapping')
    if any(not isinstance(x,str) or not x for x in tokens+outcomes) or len(set(tokens))!=len(tokens):
        raise ValueError('invalid token/outcome mapping')
    return dict(zip(tokens,outcomes))


def observation(market,observed_utc_ns,previous=None):
    condition=market['conditionId']
    if not isinstance(condition,str) or not condition: raise ValueError('missing conditionId')
    mapping=token_map(market)
    digest=hashlib.sha256(canonical(market)).hexdigest()
    if previous and (previous['condition_id']!=condition or observed_utc_ns<previous['observed_utc_ns']):
        raise ValueError('invalid observation order')
    lower=previous['observed_utc_ns'] if previous and previous['version']!=digest else None
    return {'condition_id':condition,'version':digest,'observed_utc_ns':observed_utc_ns,
            'effective_time_unknown':True,'change_observation_interval_ns':[lower,observed_utc_ns],
            'token_outcomes':mapping,'raw':market}
