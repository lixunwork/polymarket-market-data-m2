"""Immutable binary segments and crash-recoverable SQLite manifest, Linux only."""
from __future__ import annotations
import contextlib
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import struct
import time
import uuid
from pathlib import Path

MAGIC = b'M2SEG\x01\n'
PREFIX = struct.Struct('>II')
MAX_HEADER = 65536
MAX_PAYLOAD = 16 * 1024 * 1024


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


def read_records(path):
    with open(path, 'rb') as f:
        if f.read(len(MAGIC)) != MAGIC:
            raise ValueError('invalid magic')
        while True:
            p = f.read(PREFIX.size)
            if not p:
                break
            if len(p) != PREFIX.size:
                raise ValueError('truncated prefix')
            hl, pl = PREFIX.unpack(p)
            if not 0 < hl <= MAX_HEADER or pl > MAX_PAYLOAD:
                raise ValueError('invalid record length')
            h, payload = f.read(hl), f.read(pl)
            if len(h) != hl or len(payload) != pl:
                raise ValueError('truncated record')
            hdr = json.loads(h)
            if hashlib.sha256(payload).hexdigest() != hdr['payload_sha256']:
                raise ValueError('payload SHA256 mismatch')
            yield hdr, payload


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
    def __init__(self, root, *, reserve_bytes=30 * 1024**3, hook=None):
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
        self.check_space(needed + 1024*1024)
        ranges = {}
        seqs = [h['record_seq'] for h,_ in records]
        if seqs != list(range(seqs[0], seqs[0]+len(seqs))) or any(h['session_id']!=session for h,_ in records):
            raise StorageError('non-contiguous local record sequence or mixed session')
        expected = self.db.execute('SELECT COALESCE(MAX(last_seq),0)+1 FROM segments WHERE session_id=? AND status=?',(session,'COMMITTED')).fetchone()[0]
        if seqs[0] != expected:
            raise StorageError('unexpected first sequence')
        dig = hashlib.sha256()
        with open(part,'xb',buffering=256*1024) as f:
            f.write(MAGIC); dig.update(MAGIC)
            for i,(h,p) in enumerate(records):
                key = (h['source'],h['stream_type'],h['connection_id'])
                a = ranges.setdefault(key,{'source':key[0],'stream_type':key[1],'connection_id':key[2],'count':0,'frame_min':None,'frame_max':None})
                a['count'] += 1
                fs = h['frame_seq']
                if fs is not None:
                    a['frame_min'] = fs if a['frame_min'] is None else min(a['frame_min'],fs)
                    a['frame_max'] = fs if a['frame_max'] is None else max(a['frame_max'],fs)
                b = encode_record(h,p)
                f.write(b); dig.update(b)
                if i == 0: self.hook('after_first_write')
            f.flush()
            os.fsync(f.fileno())
            size = f.tell()
        syncdir(self.data)
        fsutc, fsmono = time.time_ns(), time.monotonic_ns()
        self.hook('after_file_fsync')
        utc = [h['recv_utc_ns'] for h,_ in records]
        with self.db:
            self.db.execute('''INSERT INTO segments(segment_id,session_id,segment_no,filename,status,quality,count,size_bytes,first_seq,last_seq,utc_min_ns,utc_max_ns,sha256,source_ranges,data_fsync_utc_ns,data_fsync_mono_ns) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (uid,session,no,name,'PREPARED','LOCAL_BYTES_ONLY',len(records),size,seqs[0],seqs[-1],min(utc),max(utc),dig.hexdigest(),canonical(list(ranges.values())).decode(),fsutc,fsmono))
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
        if path.stat().st_size != row['size_bytes'] or sha_file(path) != row['sha256']:
            raise ValueError('segment size/hash mismatch against recording-time digest')
        n = 0
        for h,_ in read_records(path):
            if h['session_id'] != row['session_id'] or h['record_seq'] != row['first_seq']+n:
                raise ValueError('segment sequence/session mismatch')
            n += 1
        if n != row['count'] or row['first_seq']+n-1 != row['last_seq']:
            raise ValueError('manifest count/sequence mismatch')

    def recover(self):
        # Prototype scans and verifies committed data on each startup: scalability not yet proven.
        known = set()
        for row in self.db.execute('SELECT * FROM segments ORDER BY rowid').fetchall():
            name = row['filename']
            known.update((name,name+'.part'))
            final, part = self.data/name, self.data/(name+'.part')
            if row['status'] not in ('PREPARED','COMMITTED'):
                continue
            try:
                if final.exists() and part.exists(): raise ValueError('duplicate final and partial segment')
                path = final if final.exists() else part
                if row['status']=='COMMITTED' and not final.exists(): raise ValueError('committed segment missing')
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
                observed = sha_file(path) if path.is_file() else None
                self.issue(path.name,'unindexed artifact; quarantined in place, NOT research admissible',observed)
        with self.db:
            self.db.execute("UPDATE sessions SET state='INTERRUPTED',reason='unclean exit; unpersisted tail unknown',ended_utc_ns=? WHERE state='OPEN'",(time.time_ns(),))


def manifest_read(root):
    path = (Path(root)/'manifest.sqlite').resolve()
    db = sqlite3.connect(path.as_uri()+'?mode=ro', uri=True)
    db.row_factory = sqlite3.Row
    return db


def replay(root):
    """Closed segments only; fail closed at corrupted/omitted local segment."""
    root = Path(root)
    with contextlib.closing(manifest_read(root)) as db:
        rows = db.execute("SELECT * FROM segments WHERE status IN ('COMMITTED','QUARANTINED') ORDER BY rowid").fetchall()
    for row in rows:
        if row['status'] != 'COMMITTED':
            raise StorageError(f'quarantined segment: {row["filename"]}')
        path = root/'segments'/row['filename']
        Store.validate(path,row)
        yield from read_records(path)
