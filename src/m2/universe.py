"""Deterministic group-aware collection planner; no trade/PNL optimization.
Input relationships must be externally verified from rules and complete metadata.
Unknown data is never turned into a favorable score. All rejections are retained.
"""
from decimal import Decimal
from .metadata import token_map
from .storage import canonical
import hashlib

POOL_RANK={'A':0,'B':1,'C':2,'D':3}

def choose_plan(markets,groups,observed_utc_ns,*,condition_cap=300,token_cap=500,max_connections=2):
    if not 1<=condition_cap<=300 or not 1<=token_cap<=500 or not 1<=max_connections<=5:
        raise ValueError('provisional capacity exceeded')
    # Explicit, verified group membership; merge overlapping groups so related legs never split.
    components=[];rejected=[]
    for g in groups:
        ids=set(g['conditions']);gid=g['group_id'];pool=g['pool']
        if not ids or pool not in POOL_RANK or not g.get('relationship_verified'):
            rejected.append({'group_ids':[gid],'conditions':sorted(ids),'reason':'unverified or empty relationship'});continue
        joined={'group_ids':[gid],'conditions':ids,'pool':pool}
        remaining=[]
        for c in components:
            if c['conditions']&joined['conditions']:
                joined['conditions']|=c['conditions'];joined['group_ids']+=c['group_ids']
                joined['pool']=min((joined['pool'],c['pool']),key=POOL_RANK.get)
            else:remaining.append(c)
        components=remaining+[joined]
    candidates=[]
    for c in components:
        ids=sorted(c['conditions']);reasons=[];tokens=[];versions={};moves=[];amplitudes=[];spreads=[];trades=[];fees=[]
        for cid in ids:
            m=markets.get(cid)
            if not m or not m.get('metadata_version') or m.get('observed_utc_ns',observed_utc_ns+1)>observed_utc_ns or m.get('close_utc_ns',0)<=observed_utc_ns or not m.get('active'):
                reasons.append(cid+': missing/current metadata, not active, or lifecycle unknown');continue
            try:
                tm=token_map(m['raw']); ids2=list(tm)
                if any(not t.isdigit() or len(t)>80 for t in ids2) or m['raw']['conditionId']!=cid:raise ValueError('identity')
                tokens+=ids2;versions[cid]=m['metadata_version']
            except (KeyError,ValueError,TypeError):reasons.append(cid+': invalid token mapping');continue
            q=m.get('metrics',{})
            required=('updates_per_s','price_moves_per_s','price_amplitude','median_spread','best_depth_usd','trades_per_s','fee_rate')
            try:
                if q.get('observed_utc_ns',observed_utc_ns+1)>observed_utc_ns or any(k not in q for k in required):raise ValueError('missing/time')
                values={k:Decimal(str(q[k])) for k in required}
                if any(not x.is_finite() or x<0 for x in values.values()):raise ValueError('invalid metric')
                moves.append(values['price_moves_per_s']);amplitudes.append(values['price_amplitude']);spreads.append(values['median_spread']);trades.append(values['trades_per_s']);fees.append(values['fee_rate'])
                if c['pool']=='C' and (values['updates_per_s']<Decimal('.1') or values['median_spread']>Decimal('.02') or values['best_depth_usd']<50 or values['price_moves_per_s']<=0):reasons.append(cid+': C-pool initial information/liquidity threshold')
            except (ValueError,TypeError,ArithmeticError):
                if c['pool']=='C':reasons.append(cid+': information metrics unavailable')
        out={'group_ids':sorted(c['group_ids']),'conditions':ids,'pool':c['pool'],'tokens':tokens,'metadata_versions':versions,'metrics':{cid:markets.get(cid,{}).get('metrics',{}) for cid in ids}}
        if len(set(tokens))!=len(tokens):reasons.append('duplicate token across conditions')
        if reasons:rejected.append(dict(out,reason='; '.join(reasons)));continue
        rank=(POOL_RANK[c['pool']],-min(moves,default=Decimal(0)),-min(amplitudes,default=Decimal(0)),max(spreads,default=Decimal(2)),-min(trades,default=Decimal(0)),max(fees,default=Decimal(2)),tuple(ids))
        candidates.append((rank,out))
    connections=[];chosen=[];count=0
    for _,g in sorted(candidates,key=lambda x:x[0]):
        if count+len(g['conditions'])>condition_cap or len(g['tokens'])>token_cap:
            rejected.append(dict(g,reason='whole group exceeds remaining condition or per-connection token cap'));continue
        slot=next((x for x in connections if len(x['tokens'])+len(g['tokens'])<=token_cap),None)
        if slot is None and len(connections)<max_connections:
            slot={'shard':len(connections),'tokens':[],'conditions':[],'groups':[]};connections.append(slot)
        if slot is None:rejected.append(dict(g,reason='no connection can fit entire group'));continue
        slot['tokens']+=g['tokens'];slot['conditions']+=g['conditions'];slot['groups']+=g['group_ids'];count+=len(g['conditions']);chosen.append(dict(g,reason='selected whole group by pool and information criteria'))
    result={'observed_utc_ns':observed_utc_ns,'condition_cap':condition_cap,'token_cap_per_connection':token_cap,'selected_conditions':count,'selected_groups':chosen,'rejected_groups':rejected,'connections':connections,'subscription_acknowledged':False,'capacity_verified_on_sony':False,'strategy_parameters':False}
    result['plan_id']=hashlib.sha256(canonical(result)).hexdigest();return result


def feeds_from_plan(plan):
    """Validate complete group assignments before constructing public subscriptions."""
    from .feeds import POLY,feed_specs
    copy=dict(plan);claimed=copy.pop('plan_id',None)
    if hashlib.sha256(canonical(copy)).hexdigest()!=claimed:raise ValueError('plan ID mismatch')
    if not 1<=plan['condition_cap']<=300 or not 1<=plan['token_cap_per_connection']<=500 or len(plan['connections'])>5:raise ValueError('plan bounds')
    expected={};seen=set();tokens=set()
    for group in plan['selected_groups']:
        key=tuple(group['group_ids'])
        if not key or key in expected or seen.intersection(group['conditions']) or tokens.intersection(group['tokens']):raise ValueError('duplicate group/condition/token')
        expected[key]=(set(group['conditions']),set(group['tokens']));seen.update(group['conditions']);tokens.update(group['tokens'])
    if len(seen)!=plan['selected_conditions'] or len(seen)>plan['condition_cap']:raise ValueError('condition count mismatch')
    result=[];assigned=set()
    for shard in plan['connections']:
        st=set(shard['tokens']);sc=set(shard['conditions']);gids=set(shard['groups'])
        if len(st)!=len(shard['tokens']) or len(st)>plan['token_cap_per_connection'] or len(sc)!=len(shard['conditions']):raise ValueError('shard bounds')
        keys=[key for key,(c,t) in expected.items() if set(key)<=gids]
        if not keys or assigned.intersection(keys) or set().union(*(expected[k][0] for k in keys))!=sc or set().union(*(expected[k][1] for k in keys))!=st or set().union(*(set(k) for k in keys))!=gids:raise ValueError('partial or unexpected group subscription')
        assigned.update(keys);sub=feed_specs(shard['tokens'])[0]
        if sub[0]!='polymarket' or sub[1]!=POLY:raise ValueError('no Polymarket assets')
        result.append(sub)
    if assigned!=set(expected):raise ValueError('unassigned selected group')
    return result+feed_specs(())
