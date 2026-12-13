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


class MetadataHistory:
    """Derived L1 metadata ledger. Raw L0 references remain authoritative.
    Record-order as-of queries never use later observations or future-effective inference.
    """
    def __init__(self,path):
        import sqlite3
        self.db=sqlite3.connect(path)
        self.db.row_factory=sqlite3.Row
        self.db.executescript('''CREATE TABLE IF NOT EXISTS metadata_history(
          source_session TEXT NOT NULL, record_seq INTEGER NOT NULL, condition_id TEXT NOT NULL,
          observed_ns INTEGER NOT NULL, version TEXT NOT NULL, document TEXT NOT NULL,
          PRIMARY KEY(source_session,record_seq,condition_id));
          CREATE INDEX IF NOT EXISTS md_asof ON metadata_history(source_session,condition_id,record_seq);''')
    def close(self): self.db.close()
    def __enter__(self):return self
    def __exit__(self,*args):self.close()
    def record(self,market,h,*,parent_event=None):
        session=h['session_id'];seq=h['record_seq'];cid=market['conditionId']
        previous=self.as_of_record(session,cid,seq-1)
        doc=observation(market,h['recv_utc_ns'],previous)
        # Never backdate effective time; keep original observation reference.
        doc.update(source_session=session,record_seq=seq,boot_id=h.get('boot_id'),parent_event=parent_event)
        encoded=canonical(doc).decode()
        old=self.db.execute('SELECT document FROM metadata_history WHERE source_session=? AND record_seq=? AND condition_id=?',(session,seq,cid)).fetchone()
        if old is not None:
            if old['document']!=encoded:raise ValueError('conflicting metadata at same raw reference')
            return json.loads(old['document'])
        later=self.db.execute('SELECT 1 FROM metadata_history WHERE source_session=? AND condition_id=? AND record_seq>? LIMIT 1',(session,cid,seq)).fetchone()
        if later:raise ValueError('out-of-order metadata insertion; replay fresh derived ledger')
        with self.db:self.db.execute('INSERT INTO metadata_history VALUES(?,?,?,?,?,?)',(session,seq,cid,doc['observed_utc_ns'],doc['version'],encoded))
        return doc
    def as_of_record(self,session,cid,max_record_seq):
        row=self.db.execute('SELECT document FROM metadata_history WHERE source_session=? AND condition_id=? AND record_seq<=? ORDER BY record_seq DESC LIMIT 1',(session,cid,max_record_seq)).fetchone()
        return None if row is None else json.loads(row['document'])


def ingest_metadata(root,destination,*,mode='strict'):
    """Derived metadata/parameter history from linked successful REST records only."""
    from .rest_records import RestJoin
    from .storage import replay
    from urllib.parse import urlsplit,parse_qs
    from pathlib import Path
    destination=Path(destination)
    if destination.exists():raise ValueError('fresh derived metadata destination required')
    join=RestJoin(); report={}; counts={'markets':0,'parameters':0,'rejected':0}
    with MetadataHistory(destination) as history:
        history.db.execute('''CREATE TABLE parameter_history(source_session TEXT,record_seq INTEGER,token_id TEXT,parameter TEXT,observed_ns INTEGER,document TEXT,PRIMARY KEY(source_session,record_seq,parameter))''')
        for h,p in replay(root,mode=mode,report=report):
            ob=join.consume(h,p)
            if ob is None or ob.status!=200:continue
            u=urlsplit(ob.url)
            try:
                raw=json.loads(ob.raw)
                if u.hostname=='gamma-api.polymarket.com' and u.path in ('/markets/keyset','/events/keyset'):
                    items=raw if isinstance(raw,list) else raw.get('data',raw.get('markets',raw.get('events')))
                    if not isinstance(items,list):raise ValueError('unexpected Gamma response shape')
                    for item in items:
                        if not isinstance(item,dict):counts['rejected']+=1;continue
                        markets=[item] if u.path=='/markets/keyset' else item.get('markets',[])
                        if not isinstance(markets,list):counts['rejected']+=1;continue
                        for market in markets:
                            try:
                                parent={k:v for k,v in item.items() if k!='markets'} if u.path=='/events/keyset' else None
                                history.record(market,ob.header,parent_event=parent);counts['markets']+=1
                            except (KeyError,ValueError,TypeError):counts['rejected']+=1
                elif u.hostname=='clob.polymarket.com' and u.path in ('/fee-rate','/tick-size','/neg-risk','/book'):
                    tokens=parse_qs(u.query).get('token_id',[])
                    if len(tokens)!=1:raise ValueError('ambiguous parameter identity')
                    # Preserve observed values and request/response references; no effective-time inference.
                    fields=raw if u.path!='/book' else {k:raw[k] for k in ('min_order_size','tick_size','neg_risk','market','asset_id','hash') if k in raw}
                    version=hashlib.sha256(canonical(fields)).hexdigest()
                    prior=history.db.execute('SELECT observed_ns,document FROM parameter_history WHERE source_session=? AND token_id=? AND parameter=? AND record_seq<? ORDER BY record_seq DESC LIMIT 1',(ob.header['session_id'],tokens[0],u.path,ob.header['record_seq'])).fetchone()
                    lower=prior['observed_ns'] if prior and json.loads(prior['document'])['version']!=version else None
                    doc={'values':fields,'version':version,'url':ob.url,'effective_time_unknown':True,'change_observation_interval_ns':[lower,ob.header['recv_utc_ns']],'response_metadata_seq':ob.metadata_seq}
                    with history.db:history.db.execute('INSERT INTO parameter_history VALUES(?,?,?,?,?,?)',(ob.header['session_id'],ob.header['record_seq'],tokens[0],u.path,ob.header['recv_utc_ns'],canonical(doc).decode()))
                    counts['parameters']+=1
            except (ValueError,TypeError,KeyError):counts['rejected']+=1
    return {'counts':counts,'rest_join_errors':join.errors+len(join.pending),'integrity':report,'effective_times_proven':False}
