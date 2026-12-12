"""Lossless first committed L1 application times, one transaction per L0 segment."""

import hashlib
import struct
from .codec import pack, unpack
from .storage import canonical

SCHEMA = """CREATE TABLE IF NOT EXISTS timings(
session TEXT,first INTEGER,segment TEXT UNIQUE,boot TEXT,processor_boot TEXT,
started INTEGER,n INTEGER,digest TEXT,body BLOB,PRIMARY KEY(session,first)) WITHOUT ROWID;"""
COLUMNS = (
    "session",
    "seq",
    "segment",
    "boot",
    "processor_boot",
    "started_mono",
    "mode",
    "applied_ns",
    "applied_mono",
    "processing_ns",
    "accepted",
)
MODES = ("offline", "catchup", "live", "foreign_boot")
ROW = struct.Struct(">qqqbb")


def save(p, row):
    n = len(p.times)
    first = row["first_seq"]
    if not n or n != row["count"] or first + n - 1 != p.seq or row["last_seq"] != p.seq:
        raise ValueError("timing coverage")
    key = (p.session, first, row["segment_id"], p.boot, p.processor_boot, p.started, n)
    body = pack(b"".join(ROW.pack(*r) for r in p.times), "zstd1")
    digest = hashlib.sha256(canonical(key) + body).hexdigest()
    p.db.execute("insert into timings values(?,?,?,?,?,?,?,?,?)", (*key, digest, body))
    p.times.clear()


def rows(db):
    last = {}
    for *key, digest, body in db.execute(
        "select * from timings order by session,first"
    ):
        s, first, segment, boot, processor, started, n = key
        if hashlib.sha256(canonical(key) + body).hexdigest() != digest:
            raise ValueError("timing checksum")
        data = unpack(body)
        if len(data) != n * ROW.size or first != last.get(s, 0) + 1:
            raise ValueError("timing discontinuity")
        last[s] = first + n - 1
        for i, (wall, mono, cost, ok, mode) in enumerate(ROW.iter_unpack(data)):
            yield s, first + i, segment, boot, processor, started, MODES[
                mode
            ], wall, mono, cost, (None if ok == -1 else ok)
    if (
        sum(last.values())
        != db.execute("select coalesce(sum(records),0) from blocks").fetchone()[0]
    ):
        raise ValueError("timing coverage")
