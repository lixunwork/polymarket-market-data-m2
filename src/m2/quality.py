"""Denominator-preserving quality arithmetic for planned monotonic windows.
Only independently certified intervals may be counted; no valid interval is
invented by this module. Wall clock and different boot IDs are never mixed.
"""

def merge(intervals):
    out=[]
    for a,b in sorted(intervals):
        if b<=a:raise ValueError('invalid interval')
        if out and a<=out[-1][1]:out[-1]=(out[-1][0],max(out[-1][1],b))
        else:out.append((a,b))
    return out

def intersect(a,b):
    a=merge(a);b=merge(b);i=j=0;out=[]
    while i<len(a) and j<len(b):
        lo=max(a[i][0],b[j][0]);hi=min(a[i][1],b[j][1])
        if hi>lo:out.append((lo,hi))
        if a[i][1]<=b[j][1]:i+=1
        else:j+=1
    return out

def duration(xs):return sum(b-a for a,b in xs)

def coverage(planned,validated,*,boot_id,relations=()):
    """Input validity is only for a trusted L1 caller. No certificate validator here.
    Until the Polymarket proof gate exists, call with validated={}.
    """
    def get(x):
        if x.get('boot_id')!=boot_id:raise ValueError('different boot monotonic intervals')
        return x['windows']
    per={};numerator=denominator=0;valid={};plan={}
    for cid,p in planned.items():
        plan[cid]=merge(get(p));v=validated.get(cid)
        # No certificate available means no admitted time; do not shrink plan.
        valid[cid]=intersect(plan[cid],get(v)) if v is not None else []
        n=duration(valid[cid]);d=duration(plan[cid]);numerator+=n;denominator+=d
        per[cid]={'valid_ns':n,'planned_ns':d,'unverified_ns':d-n,'checked':v is not None}
    grouped=[]
    for ids in relations:
        if not ids or any(x not in plan for x in ids):raise ValueError('relation missing planned leg')
        p=merge([window for cid in ids for window in plan[cid]]);v=valid[ids[0]]
        for cid in ids[1:]:v=intersect(v,valid[cid])
        # A missing or shorter planned leg cannot shrink the joint denominator.
        grouped.append({'conditions':list(ids),'joint_planned_ns':duration(p),'joint_valid_ns':duration(v),'plan_failed':not bool(p) or any(plan[cid]!=p for cid in ids)})
    return {'numerator_ns':numerator,'denominator_ns':denominator,'unverified_ns':denominator-numerator,'coverage':numerator/denominator if denominator else None,'per_condition':per,'relations':grouped,'certificate_validation':'external prerequisite; not granted here'}
