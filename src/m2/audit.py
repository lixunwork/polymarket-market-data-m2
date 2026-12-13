"""Read-only local manifest reconciliation, never certifies exchange completeness."""
from pathlib import Path
import contextlib
from .storage import manifest_read, Store, _segment_path


def audit(root, *, full_verify=False):
    root=Path(root)
    with contextlib.closing(manifest_read(root)) as db:
        db.execute('BEGIN')
        sessions=[dict(r) for r in db.execute('SELECT * FROM sessions ORDER BY rowid')]
        segments=[dict(r) for r in db.execute('SELECT * FROM segments ORDER BY rowid')]
        issues=[dict(r) for r in db.execute('SELECT * FROM issues ORDER BY id')]
    # Intended for quiescent data. A concurrent writer makes directory/manifest views non-atomic.
    paths={p.name for p in (root/'segments').iterdir()}
    known={n for r in segments for n in (r['filename'],r['filename']+'.part')}
    accounted={r['path'] for r in issues}
    unindexed=sorted(paths-known)
    unresolved=[n for n in unindexed if n not in accounted]
    committed=[r for r in segments if r['status']=='COMMITTED']
    missing=[r['filename'] for r in committed if r['filename'] not in paths]
    duplicate=[r['filename'] for r in segments if r['filename'] in paths and r['filename']+'.part' in paths]
    verification=[]
    if full_verify:
        for r in committed:
            try:
                Store.validate(_segment_path(root/'segments',r['filename']),r)
                verification.append({'filename':r['filename'],'ok':True})
            except Exception as e:
                verification.append({'filename':r['filename'],'ok':False,'reason':str(e)})
    result=[]
    for session in sessions:
        group=[r for r in segments if r['session_id']==session['session_id']]
        last=max((r['last_seq'] for r in group),default=0)
        total=session['last_received_seq']
        result.append({'session_id':session['session_id'],'state':session['state'],'recorded_receive_count':total,
                       'committed_records_claimed':sum(r['count'] for r in group if r['status']=='COMMITTED'),
                       'quarantined_records_claimed':sum(r['count'] for r in group if r['status']=='QUARANTINED'),
                       'prepared_records_claimed':sum(r['count'] for r in group if r['status']=='PREPARED'),
                       'known_received_tail_not_indexed':None if total is None else max(0,total-last),
                       'crash_tail_unknown':session['state']=='INTERRUPTED','upstream_complete_proven':False,
                       'reason':session['reason']})
    files={n for n in paths if n.endswith('.seg')}
    indexed_files={r['filename'] for r in committed}&files
    return {'scope':'local bytes; offline or quiescent view only; no strict admission',
            'active_sessions':sum(s['state']=='OPEN' for s in sessions),
            'manifest_coverage_of_physical_final_files':{'numerator':len(indexed_files),'denominator':len(files),
                'unindexed_or_not_committed':len(files-indexed_files)},
            'manifest_committed':len(committed),'missing_committed_files':missing,'duplicate_final_and_partial':duplicate,
            'unindexed_artifacts':unindexed,'unresolved_unindexed_artifacts':unresolved,
            'quarantined_segments':[r['filename'] for r in segments if r['status']=='QUARANTINED'],
            'hash_checks':{'matched':sum(r['ok'] for r in verification),'failed':sum(not r['ok'] for r in verification),'unchecked':len(committed)-len(verification)},
            'verification':verification,'sessions':result,'issues':issues,'strict_admission':False}
