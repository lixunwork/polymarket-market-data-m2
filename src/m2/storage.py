"""Immutable binary segments and crash-recoverable SQLite manifest, Linux only."""
from __future__ import annotations
import contextlib
import fcntl
import hashlib
import io
import json
import os
import shutil
import sqlite3
import struct
import stat
import time
import uuid
from pathlib import Path
from .codec import CODECS, COMPRESSED_MAGIC, COMPRESSED_HEADER, MAX_LOGICAL, MAX_STORED, pack, unpack

MAGIC = b'M2SEG\x01\n'
PREFIX = struct.Struct('>II')
MAX_HEADER = 65536
MAX_PAYLOAD = 16 * 1024 * 1024
DEFAULT_PAYLOAD = 8 * 1024 * 1024


def canonical(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')


def syncdir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sha_file(path):
    with open(path, 'rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def encode_record(header, payload):
    h = dict(header)
    h['payload_sha256'] = hashlib.sha256(payload).hexdigest()
    b = canonical(h)
    if len(b) > MAX_HEADER or len(payload) > MAX_PAYLOAD:
        raise ValueError('record exceeds format bounds')
    return PREFIX.pack(len(b), len(payload)) + b + payload


def _parse_records(f):
    if f.read(len(MAGIC)) != MAGIC:
        raise ValueError('invalid magic')
    total=len(MAGIC)
    while True:
        p=f.read(PREFIX.size)
        if not p: break
        if len(p)!=PREFIX.size: raise ValueError('truncated prefix')
        hl,pl=PREFIX.unpack(p)
        total+=PREFIX.size+hl+pl
        if not 0<hl<=MAX_HEADER or pl>MAX_PAYLOAD or total>MAX_LOGICAL:
            raise ValueError('invalid record length or segment bounds')
        h,payload=f.read(hl),f.read(pl)
        if len(h)!=hl or len(payload)!=pl: raise ValueError('truncated record')
        hdr=json.loads(h)
        if hashlib.sha256(payload).hexdigest()!=hdr['payload_sha256']:
            raise ValueError('payload SHA256 mismatch')
        yield hdr,payload


def _regular(path):
    st=Path(path).lstat()
    if not stat.S_ISREG(st.st_mode): raise ValueError("segment is not a regular file")
    return st

def _segment_path(directory,name):
    if not isinstance(name,str) or Path(name).name!=name or not name.endswith(".seg"):
        raise ValueError("invalid manifest segment filename")
    return directory/name

def read_records(path):
    _regular(path)
    with open(path,'rb') as f:
        magic=f.read(len(MAGIC)); f.seek(0)
        if magic==COMPRESSED_MAGIC:
            data=f.read(MAX_STORED+1)
            if len(data)>MAX_STORED: raise ValueError('stored segment exceeds hard limit')
            yield from _parse_records(io.BytesIO(unpack(data)))
        else:
            yield from _parse_records(f)


SCHEMA = '''
CREATE TABLE IF NOT EXISTS sessions(
 session_id TEXT PRIMARY KEY, boot_id TEXT NOT NULL, started_utc_ns INTEGER NOT NULL,
 state TEXT NOT NULL, ended_utc_ns INTEGER, last_received_seq INTEGER,
 reason TEXT, upstream_complete INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS segments(
 segment_id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES sessions(session_id),
 segment_no INTEGER NOT NULL, filename TEXT UNIQUE NOT NULL, status TEXT NOT NULL,
 quality TEXT NOT NULL, count INTEGER NOT NULL, size_bytes INTEGER NOT NULL,
 first_seq INTEGER NOT NULL, last_seq INTEGER NOT NULL,
 utc_min_ns INTEGER NOT NULL, utc_max_ns INTEGER NOT NULL,
 sha256 TEXT NOT NULL, source_ranges TEXT NOT NULL,
 data_fsync_utc_ns INTEGER NOT NULL, data_fsync_mono_ns INTEGER NOT NULL,
 commit_observed_before_txn_utc_ns INTEGER, recovered INTEGER NOT NULL DEFAULT 0,
 codec TEXT NOT NULL DEFAULT 'none', logical_bytes INTEGER,
 UNIQUE(session_id,segment_no));
CREATE TABLE IF NOT EXISTS issues(
 id INTEGER PRIMARY KEY, path TEXT NOT NULL, reason TEXT NOT NULL,
 observed_utc_ns INTEGER NOT NULL, observed_sha256 TEXT,
 evidence_origin TEXT NOT NULL, UNIQUE(path,reason));
'''


class StorageError(RuntimeError): pass
class AlreadyRunning(StorageError): pass


class Store:
    """Single writer. No production service or automatic network collection."""
    def __init__(self, root, *, reserve_bytes=30 * 1024**3, hook=None, codec="none", full_scrub=False):
        if codec not in CODECS: raise ValueError("unsupported codec")
        if codec.startswith("zstd"):
            from .codec import libzstd
            libzstd()
        self.codec=codec
        self.full_scrub=full_scrub
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.data = self.root / 'segments'
        self.data.mkdir(exist_ok=True)
        self.reserve = reserve_bytes
        self.hook = hook or (lambda phase: None)
        self.lock = open(self.root / 'writer.lock', 'a+b')
        self.db = None
        try:
            try:
                fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise AlreadyRunning('writer lock already held') from e
            self.db = sqlite3.connect(self.root / 'manifest.sqlite', timeout=5, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA foreign_keys=ON')
            self.db.executescript(SCHEMA)
            columns={r[1] for r in self.db.execute("PRAGMA table_info(segments)")}
            with self.db:
                if "codec" not in columns: self.db.execute("ALTER TABLE segments ADD COLUMN codec TEXT NOT NULL DEFAULT 'none'")
                if "logical_bytes" not in columns: self.db.execute("ALTER TABLE segments ADD COLUMN logical_bytes INTEGER")
            self.db.execute("CREATE INDEX IF NOT EXISTS idx_segment_status_session ON segments(status,session_id,last_seq)")
            syncdir(self.root)
            self.recover()
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
        self.lock.close()

    def __enter__(self): return self
    def __exit__(self, *exc): self.close()

    def issue(self, path, reason, observed_hash=None):
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO issues(path,reason,observed_utc_ns,observed_sha256,evidence_origin) VALUES(?,?,?,?,?)',
                (str(path), reason, time.time_ns(), observed_hash, 'recovery_observation' if observed_hash else 'local_control'))

    def start_session(self, session_id, boot_id):
        with self.db:
            self.db.execute('INSERT INTO sessions(session_id,boot_id,started_utc_ns,state) VALUES(?,?,?,?)', (session_id,boot_id,time.time_ns(),'OPEN'))

    def end_session(self, session_id, received, reason=None):
        with self.db:
            self.db.execute('UPDATE sessions SET state=?,ended_utc_ns=?,last_received_seq=?,reason=? WHERE session_id=?',
                ('FAILED' if reason else 'CLOSED',time.time_ns(),received,reason,session_id))

    def check_space(self, needed):
        if shutil.disk_usage(self.root).free < self.reserve + needed:
            raise StorageError('disk reserve reached; recording stopped')

    def _mark_committed(self, segment_id, recovered=False):
        with self.db:
            self.db.execute('UPDATE segments SET status=?,commit_observed_before_txn_utc_ns=?,recovered=? WHERE segment_id=? AND status=?',
                ('COMMITTED',time.time_ns(),int(recovered),segment_id,'PREPARED'))

    def commit(self, session, no, records):
        if not records:
            return None
        uid = uuid.uuid4().hex
        name = f'{session}-{no:09d}-{uid}.seg'
        part, final = self.data / (name+'.part'), self.data / name
        # All overhead reserved conservatively, actual file length rechecked below.
        needed = len(MAGIC) + sum(len(p) + len(canonical(h)) + 128 for h,p in records)
        if needed>MAX_LOGICAL: raise StorageError("segment logical limit exceeded")
        self.check_space(needed + needed//10 + 1024*1024)
        ranges = {}
        seqs = [h['record_seq'] for h,_ in records]
        if seqs != list(range(seqs[0], seqs[0]+len(seqs))) or any(h['session_id']!=session for h,_ in records):
            raise StorageError('non-contiguous local record sequence or mixed session')
        expected = self.db.execute('SELECT COALESCE(MAX(last_seq),0)+1 FROM segments WHERE session_id=? AND status=?',(session,'COMMITTED')).fetchone()[0]
        if seqs[0] != expected:
            raise StorageError('unexpected first sequence')
        # Bounded by MAX_LOGICAL; independent compressed segments are seekable by manifest.
        logical=io.BytesIO(); logical.write(MAGIC)
        for h,p in records:
            key=(h['source'],h['stream_type'],h['connection_id'])
            a=ranges.setdefault(key,{'source':key[0],'stream_type':key[1],'connection_id':key[2],'count':0,'frame_min':None,'frame_max':None})
            a['count']+=1
            fs=h['frame_seq']
            if fs is not None:
                a['frame_min']=fs if a['frame_min'] is None else min(a['frame_min'],fs)
                a['frame_max']=fs if a['frame_max'] is None else max(a['frame_max'],fs)
            logical.write(encode_record(h,p))
        raw=logical.getvalue(); stored=pack(raw,self.codec)
        digest=hashlib.sha256(stored).hexdigest()
        with open(part,'xb',buffering=256*1024) as f:
            # Write a prefix first to preserve a real partial-write crash checkpoint.
            cut=max(1,len(stored)//2)
            f.write(stored[:cut]); f.flush()
            self.hook('after_first_write')
            f.write(stored[cut:]); f.flush(); os.fsync(f.fileno()); size=f.tell()
        syncdir(self.data)
        fsutc, fsmono = time.time_ns(), time.monotonic_ns()
        self.hook('after_file_fsync')
        utc = [h['recv_utc_ns'] for h,_ in records]
        with self.db:
            self.db.execute('''INSERT INTO segments(segment_id,session_id,segment_no,filename,status,quality,count,size_bytes,first_seq,last_seq,utc_min_ns,utc_max_ns,sha256,source_ranges,data_fsync_utc_ns,data_fsync_mono_ns,codec,logical_bytes) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (uid,session,no,name,'PREPARED','LOCAL_BYTES_ONLY',len(records),size,seqs[0],seqs[-1],min(utc),max(utc),digest,canonical(list(ranges.values())).decode(),fsutc,fsmono,self.codec,len(raw)))
            self.hook('before_prepare_commit')
        self.hook('after_prepare')
        if final.exists(): raise StorageError('segment filename collision')
        os.rename(part, final)
        syncdir(self.data)
        self.hook('after_rename')
        self._mark_committed(uid)
        self.hook('after_commit')
        return {'segment_id':uid,'last_seq':seqs[-1],'data_fsync_mono_ns':fsmono,'commit_ack_mono_ns':time.monotonic_ns()}

    @staticmethod
    def validate(path, row):
        st=_regular(path)
        if st.st_size != row['size_bytes'] or st.st_size>MAX_STORED or sha_file(path) != row['sha256']:
            raise ValueError('segment size/hash mismatch against recording-time digest')
        if 'codec' in row.keys():
            with open(path,'rb') as f:
                m=f.read(len(MAGIC))
                if m==COMPRESSED_MAGIC:
                    header=f.read(COMPRESSED_HEADER.size)
                    if len(header)!=COMPRESSED_HEADER.size: raise ValueError('truncated compressed header')
                    cid,logical=COMPRESSED_HEADER.unpack(header)
                    if row['codec'] not in CODECS or CODECS[row['codec']]!=cid or row['logical_bytes']!=logical: raise ValueError('manifest codec/logical size mismatch')
                elif m!=MAGIC or row['codec']!='none' or row['logical_bytes'] not in (None,st.st_size):
                    raise ValueError('manifest uncompressed format mismatch')
        n = 0
        for h,_ in read_records(path):
            if h['session_id'] != row['session_id'] or h['record_seq'] != row['first_seq']+n:
                raise ValueError('segment sequence/session mismatch')
            n += 1
        if n != row['count'] or row['first_seq']+n-1 != row['last_seq']:
            raise ValueError('manifest count/sequence mismatch')

    def recover(self):
        # Fast startup: reconcile directory metadata and validate only PREPARED
        # segments. A full cryptographic scrub is explicit and mandatory before
        # strict offline replay. Same-size bit rot is NOT cleared by fast startup.
        known = set()
        for row in self.db.execute('SELECT * FROM segments ORDER BY rowid').fetchall():
            name = row['filename']
            known.update((name,name+'.part'))
            if row['status'] not in ('PREPARED','COMMITTED'):
                continue
            try:
                final=_segment_path(self.data,name); part=self.data/(name+'.part')
                if final.exists() and part.exists(): raise ValueError('duplicate final and partial segment')
                path = final if final.exists() else part
                if row['status']=='COMMITTED' and not final.exists(): raise ValueError('committed segment missing')
                if _regular(path).st_size!=row["size_bytes"]: raise ValueError("segment size mismatch")
                if row["status"]=="PREPARED" or self.full_scrub:
                    self.validate(path,row)
                if row['status']=='PREPARED':
                    if path == part:
                        os.rename(part,final)
                    syncdir(self.data)
                    self._mark_committed(row['segment_id'], True)
            except (OSError,ValueError,KeyError,TypeError) as e:
                with self.db:
                    self.db.execute("UPDATE segments SET status='QUARANTINED',quality='INVALID' WHERE segment_id=?",(row['segment_id'],))
                self.issue(name,f'integrity: {e}')
        for path in sorted(self.data.iterdir()):
            if path.name not in known:
                st=path.lstat()
                observed = sha_file(path) if stat.S_ISREG(st.st_mode) and st.st_size<=MAX_STORED else None
                self.issue(path.name,'unindexed artifact; quarantined in place, NOT research admissible',observed)
        with self.db:
            self.db.execute("UPDATE sessions SET state='INTERRUPTED',reason='unclean exit; unpersisted tail unknown',ended_utc_ns=? WHERE state='OPEN'",(time.time_ns(),))


def manifest_read(root):
    path = (Path(root)/'manifest.sqlite').resolve()
    db = sqlite3.connect(path.as_uri()+'?mode=ro', uri=True)
    db.row_factory = sqlite3.Row
    return db


def _snapshot(root):
    with contextlib.closing(manifest_read(root)) as db:
        db.execute('BEGIN')
        sessions=[dict(r) for r in db.execute('SELECT * FROM sessions ORDER BY rowid')]
        rows=[dict(r) for r in db.execute('SELECT * FROM segments ORDER BY rowid')]
        issues=[dict(r) for r in db.execute('SELECT * FROM issues ORDER BY id')]
    return sessions,rows,issues


def _preflight(root,sessions,rows,issues):
    """Strict LOCAL recording gate. Does not certify upstream or L1 validity."""
    from .rest_records import RestJoin
    errors=[]
    paths={p.name for p in (root/'segments').iterdir()}
    known={r['filename'] for r in rows}
    extras=sorted(paths-known)
    if extras: errors.append('unindexed/partial artifacts: '+','.join(extras[:8]))
    if issues: errors.append(f'{len(issues)} recorded integrity issue(s)')
    session_ids={s['session_id'] for s in sessions}
    grouped={}
    for r in rows: grouped.setdefault(r['session_id'],[]).append(r)
    if any(r['session_id'] not in session_ids for r in rows): errors.append('segment references missing session')
    for s in sessions:
        sid=s['session_id']; group=sorted(grouped.get(sid,[]),key=lambda r:r['segment_no'])
        if s['state']!='CLOSED' or s['last_received_seq'] is None or s['reason']:
            errors.append(f'{sid}: session {s["state"]}, unknown/failed tail')
        expected=1; frames={}; rest_join=RestJoin()
        for no,r in enumerate(group,1):
            if r['segment_no']!=no or r['first_seq']!=expected or r['last_seq']-r['first_seq']+1!=r['count']:
                errors.append(f'{sid}: segment/record sequence discontinuity at {r["filename"]}')
            expected=r['last_seq']+1
            if r['status']!='COMMITTED':
                errors.append(f'{r["filename"]}: {r["status"]}'); continue
            try:
                if r['filename'] not in paths: raise ValueError('missing physical segment')
                path=_segment_path(root/'segments',r['filename']); Store.validate(path,r)
                for h,payload in read_records(path):
                    if h['boot_id']!=s['boot_id']: raise ValueError('boot mismatch')
                    if h['stream_type']=='ws_message':
                        key=(h['source'],h['connection_id']); n=frames.get(key,0)+1
                        if h['frame_seq']!=n: raise ValueError('local WS frame sequence discontinuity')
                        frames[key]=n
                    rest_join.consume(h,payload)
                    if h['stream_type'] in ('gap','rest_partial_response','disconnect','connection_failure','source_halted'):
                        # Strict whole-run policy is intentionally conservative: even a
                        # planned close requires a separately certified observation window.
                        errors.append(f'{sid}/{h["record_seq"]}: explicit gap or disconnect ({h["stream_type"]})')
            except (OSError,ValueError,TypeError,KeyError,RuntimeError) as e:
                errors.append(f'{r["filename"]}: {e}')
        if s['last_received_seq']!=expected-1: errors.append(f'{sid}: session tail count mismatch')
        if rest_join.errors or rest_join.pending: errors.append(f'{sid}: incomplete or mismatched REST request/response evidence')
    return errors


def replay(root, *, mode='strict', report=None):
    """Strict default: verify whole offline recording BEFORE returning any record.

    Exploratory mode is explicit; can follow a committed snapshot during L0
    recording without taking its writer lock. It never grants research validity.
    Caller can supply report to receive completeness findings and limitations.
    """
    if mode not in ('strict','exploratory'): raise ValueError('unknown replay mode')
    root=Path(root)
    with contextlib.ExitStack() as stack:
        if mode=='strict':
            # Read-only shared lock excludes an active writer for preflight and yield.
            lock=stack.enter_context(open(root/'writer.lock','rb'))
            try: fcntl.flock(lock,fcntl.LOCK_SH|fcntl.LOCK_NB)
            except BlockingIOError as e: raise StorageError('strict replay requires offline/quiescent dataset') from e
        sessions,rows,issues=_snapshot(root)
        order={s['session_id']:i for i,s in enumerate(sessions)}
        rows.sort(key=lambda r:(order.get(r['session_id'],len(order)),r['segment_no']))
        errors=_preflight(root,sessions,rows,issues) if mode=='strict' else []
        if mode=='exploratory':
            paths={p.name for p in (root/'segments').iterdir()}
            errors.extend('unindexed/partial: '+n for n in sorted(paths-{r['filename'] for r in rows}))
            errors.extend(f'{s["session_id"]}: {s["state"]}' for s in sessions if s['state']!='CLOSED')
            errors.extend(f'{r["filename"]}: {r["status"]}' for r in rows if r['status']!='COMMITTED')
            errors.extend(f'{r["path"]}: {r["reason"]}' for r in issues)
            for s in sessions:
                expected=1
                for r in (r for r in rows if r['session_id']==s['session_id']):
                    if r['first_seq']!=expected: errors.append(f'{s["session_id"]}: sequence gap before {r["filename"]}')
                    expected=r['last_seq']+1
                if s['last_received_seq'] is not None and s['last_received_seq']!=expected-1:
                    errors.append(f'{s["session_id"]}: session tail mismatch')
        if report is not None:
            report.update(mode=mode,local_integrity_passed=(mode=='strict' and not errors),issues=errors,
                          upstream_complete_proven=False,strict_research_admission=False,
                          session_boundaries_unknown=max(0,len(sessions)-1),
                          cross_session_continuity_proven=False)
        if mode=='strict' and errors:
            raise StorageError('strict replay refused: '+'; '.join(errors[:12]))
        for row in rows:
            if row['status']=='PREPARED' and mode=='exploratory': continue
            if row['status']!='COMMITTED': raise StorageError(f'quarantined segment: {row["filename"]}')
            path=_segment_path(root/'segments',row['filename']); Store.validate(path,row)
            for h,p in read_records(path):
                if mode=='exploratory' and h['stream_type'] in ('gap','disconnect','rest_partial_response','connection_failure','source_halted'):
                    errors.append(f'{h["session_id"]}/{h["record_seq"]}: {h["stream_type"]}')
                yield h,p
