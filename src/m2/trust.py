"""Event-time grading, independent from the existing strict research gate."""

import datetime
import json
import re
from collections import Counter
from .admission import admission
from .storage import canonical
from .codec import pack

SCHEMA = """
CREATE TABLE IF NOT EXISTS trust(
 session TEXT,boot TEXT,source TEXT,conn TEXT,token TEXT,first INTEGER,last INTEGER,
 begin_ns INTEGER,end_ns INTEGER,grade TEXT,reason TEXT,events INTEGER,closed TEXT,
 PRIMARY KEY(session,source,conn,token,first)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS blocks(
 segment TEXT PRIMARY KEY,session TEXT,first INTEGER,last INTEGER,records INTEGER,days BLOB) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS evidence_groups(
 session TEXT,conn TEXT,market TEXT,day INTEGER,runs TEXT,n INTEGER,revoked_at INTEGER,
 PRIMARY KEY(session,conn,market,day,runs)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS conflicts(
 session TEXT,detected INTEGER,token TEXT,detail TEXT,PRIMARY KEY(session,detected,token)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS profile(mode TEXT PRIMARY KEY);
"""


def window(db, session, boot, legs, start, end, *, explore=False):
    legs = list(legs)
    if not legs or len(set(legs)) != len(legs) or end <= start:
        raise ValueError("invalid window")
    if (
        explore
        and not db.execute(
            "select 1 from sqlite_master where type='table' and name='evidence_groups'"
        ).fetchone()
    ):
        raise ValueError("legacy B grades require fresh L0 replay")
    output = []
    for src, conn, token in legs:
        rows = db.execute(
            """SELECT first,last,grade FROM trust WHERE session=? AND boot=? AND
        source=? AND conn=? AND token=? AND begin_ns<=? AND end_ns>=? AND grade!='C'""",
            (session, boot, src, conn, token, start, end),
        ).fetchall()
        if len(rows) != 1 or (not explore and rows[0][2] != "A"):
            raise ValueError("not covered by one permitted run")
        output.append(tuple(rows[0]))
    return output


class Trust:
    def __init__(self, db, compact):
        self.db = db
        if (
            db.execute(
                "select count(*) from sqlite_master where name in ('profile','evidence_groups')"
            ).fetchone()[0]
            == 1
        ):
            raise ValueError("legacy L1 requires fresh L0 replay")
        db.executescript(SCHEMA)
        mode = "compact" if compact else "full"
        row = db.execute("select mode from profile").fetchone()
        if row and row[0] != mode:
            raise ValueError("choose a new output for a different L1 profile")
        db.execute("insert or ignore into profile values(?)", (mode,))
        db.commit()
        self.live = {}
        self.totals = {}
        self.days = {}
        self.dirty = set()
        self.pending = Counter()

    def bump(self, label, n=1):
        self.day[label] += n
        self.totals[label] = self.totals.get(label, 0) + n

    def start(self, h):
        utc = h["recv_utc_ns"]
        self.day = self.days.setdefault(utc // 86400000000000, Counter())
        self.day["records"] += 1
        if h["stream_type"] == "ws_message":
            self.day["ws"] += 1
        if h["stream_type"] == "gap":
            self.bump("transport_gaps")
        if h["stream_type"] == "disconnect":
            self.bump("disconnects")
        if h["stream_type"] == "subscription_attempt":
            self.bump("subscription_batches")
        if h["stream_type"] == "unsubscribe_sent":
            self.bump("unsubscription_writes")

    def write(self, k, why=None):
        r = self.live[k]
        self.db.execute(
            "insert or replace into trust values(?,?,?,?,?,?,?,?,?,?,?,?,?)", (*r, why)
        )
        self.dirty.discard(k)

    def close(self, k, why):
        if k in self.live:
            self.write(k, why)
            del self.live[k]

    def cut(self, why, source=None, conn=None, tokens=None):
        for key in list(self.live):
            s, c, t = key
            if (
                (source is None or source == s)
                and (conn is None or conn == c)
                and (tokens is None or t in tokens)
            ):
                self.close(key, why)

    def step(self, h, key, grade, reason):
        now = h["recv_mono_ns"]
        seq = h["record_seq"]
        old = self.live.get(key)
        if old and (
            old[9] != grade
            or old[10] != reason
            or old[8] > now
            or old[1] != h["boot_id"]
        ):
            self.close(key, reason if old[8] <= now else "clock regression")
        if key not in self.live:
            self.live[key] = [
                h["session_id"],
                h["boot_id"],
                *key,
                seq,
                seq,
                now,
                now,
                grade,
                reason,
                0,
            ]
        r = self.live[key]
        r[6] = seq
        r[8] = now
        r[11] += 1
        self.dirty.add(key)

    def groups(self):
        # One count per event, even if it updates multiple outcomes. Aggregate
        # by the exact set of runs so an invalidation can follow shared events.
        self.db.executemany(
            """INSERT INTO evidence_groups VALUES(?,?,?,?,?,?,NULL)
            ON CONFLICT(session,conn,market,day,runs) DO UPDATE SET n=n+excluded.n""",
            ((*k[:4], json.dumps(k[4]), n) for k, n in self.pending.items()),
        )
        self.pending.clear()

    def quarantine(self, h, item):
        self.groups()
        session, conn, market = h["session_id"], item["conn"], item["market"]
        seq = h["record_seq"]
        key = ("polymarket", conn, item["token"])
        live = self.live.get(key)
        why = (
            "independent full-depth mismatch"
            if item["origin"] == "rest"
            else "same-marker full-depth mismatch"
        )
        affected = set()
        removed = 0
        if live and live[9] == "B":
            affected.add((item["token"], live[5]))
            groups = [
                (day, raw, n, set(map(tuple, json.loads(raw))))
                for day, raw, n in self.db.execute(
                    "select day,runs,n from evidence_groups where session=? and conn=? and market=? and revoked_at is null",
                    (session, conn, market),
                )
            ]
            # Transitive closure across joint price changes. No time overlap
            # heuristic and no propagation to other connections or markets.
            while True:
                size = len(affected)
                for _, _, _, runs in groups:
                    if runs & affected:
                        affected.update(runs)
                if len(affected) == size:
                    break
            for token, first in affected:
                k = ("polymarket", conn, token)
                if k in self.live and self.live[k][5] == first:
                    self.close(k, why)
                changed = self.db.execute(
                    """update trust set grade='C',reason=?,closed=?
                 where session=? and source='polymarket' and conn=? and token=? and first=? and grade='B'""",
                    (why, why, session, conn, token, first),
                )
                if changed.rowcount != 1:
                    raise RuntimeError("missing B run")
            for day, raw, n, runs in groups:
                if not runs & affected:
                    continue
                self.db.execute(
                    """update evidence_groups set revoked_at=? where
                   session=? and conn=? and market=? and day=? and runs=?""",
                    (seq, session, conn, market, day, raw),
                )
                removed += n
                for label, num in (
                    ("polymarket.B", -n),
                    ("polymarket.C", n),
                    ("reject.retroactive " + why, n),
                ):
                    self.days.setdefault(day, Counter())[label] += num
                    self.totals[label] = self.totals.get(label, 0) + num
            if not removed:
                raise RuntimeError("unaccounted B run")
        self.db.execute(
            "insert into conflicts values(?,?,?,?)",
            (
                session,
                seq,
                item["token"],
                json.dumps(
                    dict(item, revoked_runs=sorted(affected), revoked_events=removed)
                ),
            ),
        )
        self.bump("conflict." + item["origin"])

    def flush(self, row):
        self.groups()
        for key in list(self.dirty):
            self.write(key)
        self.db.execute(
            "INSERT OR REPLACE INTO blocks VALUES(?,?,?,?,?,?)",
            (
                row["segment_id"],
                row["session_id"],
                row["first_seq"],
                row["last_seq"],
                row["count"],
                pack(canonical(self.days), "zstd1"),
            ),
        )
        self.days.clear()

    def poly(self, p, h, events, ok):
        conn = h["connection_id"]
        src = "polymarket"
        touched = Counter(
            t
            for e in events
            if e["event_type"] in ("book", "price_change")
            for t in (x["asset_id"] for x in e.get("price_changes", [e]))
        )
        for e in events:
            kind = e["event_type"]
            if kind not in ("book", "price_change"):
                continue
            ids = {x["asset_id"] for x in e.get("price_changes", [e])}
            outcomes = []
            for t in sorted(ids):
                b = p.poly.books.get(t)
                key = (src, conn, t)
                prior = self.live.get(key)
                market = p.members.get(e.get("market"))
                why = None
                if not ok:
                    why = p.poly.last_error or "rejected frame"
                elif touched[t] > 1:
                    why = "ambiguous repeated token in batch"
                elif not b or b.state != "SYNCING":
                    why = b.reason if b else "unknown token"
                elif b.connection != (
                    p.session,
                    conn,
                ) or t not in p.poly.subscriptions.get(b.connection, set()):
                    why = "wrong connection"
                elif b.condition_id != e.get("market"):
                    why = "condition mismatch"
                elif not market or t not in market["outcomes"]:
                    why = "not in active plan"
                elif market.get("close_ns", 2**63 - 1) <= h["recv_utc_ns"]:
                    why = "expired"
                elif b.last_record_seq != h["record_seq"]:
                    why = "unapplied update"
                elif not b.bids or not b.asks:
                    why = "one-sided or empty depth"
                elif not isinstance(b.state_hash, str) or not re.fullmatch(
                    "[0-9a-fA-F]{40}", b.state_hash
                ):
                    why = "missing state hash"
                elif kind == "price_change":
                    if not prior or prior[9] != "B":
                        why = "fresh snapshot required"
                    elif p.poly.quote_trace.get(t, (None,))[0] != "match":
                        why = "no matching attached quote"
                if prior and prior[8] > h["recv_mono_ns"]:
                    why = "receive time regression"
                outcomes.append((key, why))
            fault = next((reason for _, reason in outcomes if reason), None)
            for key, why in outcomes:
                self.step(
                    h,
                    key,
                    "C" if fault else "B",
                    why
                    or (
                        "paired event rejected"
                        if fault
                        else "local snapshot and checked updates"
                    ),
                )
            if fault:
                self.bump("reject." + fault)
            if outcomes and not fault:
                runs = tuple((key[2], self.live[key][5]) for key, _ in outcomes)
                self.pending[
                    (
                        h["session_id"],
                        conn,
                        e["market"],
                        h["recv_utc_ns"] // 86400000000000,
                        runs,
                    )
                ] += 1
            self.bump("polymarket." + ("C" if fault or not outcomes else "B"))

    def external(self, h, source, conn, symbol, b):
        key = (source, conn, symbol)
        if not b.bridged or not b.bids or not b.asks:
            grade, why = "C", b.state
        elif admission(b) == "VALID":
            grade, why = "A", "sequenced and independently checked public depth"
        else:
            grade, why = "B", "bridged public depth awaiting equal-ID check"
        self.step(h, key, grade, why)
        self.bump(source + "." + grade)


def daily(db):
    from .codec import unpack

    result = {}
    for (data,) in db.execute("SELECT days FROM blocks"):
        for day, counts in json.loads(unpack(data)).items():
            key = (
                datetime.date(1970, 1, 1) + datetime.timedelta(days=int(day))
            ).isoformat()
            result.setdefault(key, Counter()).update(counts)
    return result
