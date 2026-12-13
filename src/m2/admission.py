"""A native cursor and an independent equal-depth checkpoint are both required.
A cursor certifies only the scope of the source, never other venues or settlement.
"""

import hashlib
from decimal import Decimal
from .storage import canonical


def mirror(yes, no):
    """Expose a single canonical ladder only when both binary representations agree."""
    if (yes.outcome.lower(), no.outcome.lower()) not in (("yes", "no"), ("up", "down")):
        raise ValueError("unverified binary pair")
    if (
        yes.token == no.token
        or not yes.condition_id
        or yes.condition_id != no.condition_id
        or not yes.connection
        or yes.connection != no.connection
        or any(b.state not in ("SYNCING", "VALID") for b in (yes, no))
    ):
        return None
    if yes.bids != {Decimal(1) - p: q for p, q in no.asks.items()} or yes.asks != {
        Decimal(1) - p: q for p, q in no.bids.items()
    }:
        raise ValueError("mirror size or level mismatch")
    return yes.bids.copy(), yes.asks.copy()


def admission(book):
    if not hasattr(book, "bridged"):
        # Public Polymarket market events contain no documented predecessor link.
        # Clock, payload hash, local frame sequence and REST equality cannot supply one.
        return (
            book.state
            if book.state in ("POLLUTED", "DISCONNECTED", "UNINITIALIZED", "BLOCKED")
            else "SYNCING"
        )
    if (
        book.bridged
        and book.checked_id is not None
        and book.checked_id <= book.last
        and book.bids
        and book.asks
    ):
        return "VALID"
    return "SYNCING" if book.bridged else book.state


class Intervals:
    def __init__(self, db):
        self.db = db
        self.live = {}
        db.execute(
            """CREATE TABLE IF NOT EXISTS intervals(
            id TEXT PRIMARY KEY,session TEXT,boot TEXT,source TEXT,connection TEXT,token TEXT,
            start_seq INTEGER,end_seq INTEGER,start_mono INTEGER,end_mono INTEGER,scope TEXT)"""
        )

    def step(self, h, source, conn, token, book):
        key = (source, conn, token)
        if admission(book) != "VALID" or not conn:
            self.live.pop(key, None)
            return None
        if key in self.live:
            row = self.db.execute(
                "SELECT session,boot,end_mono FROM intervals WHERE id=?",
                (self.live[key],),
            ).fetchone()
            if (
                not row
                or tuple(row[:2]) != (h["session_id"], h["boot_id"])
                or h["recv_mono_ns"] < row[2]
            ):
                self.live.pop(key)
        if key not in self.live:
            ident = hashlib.sha256(
                canonical([h["session_id"], h["boot_id"], *key, h["record_seq"]])
            ).hexdigest()
            self.live[key] = ident
            self.db.execute(
                "INSERT OR IGNORE INTO intervals VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    ident,
                    h["session_id"],
                    h["boot_id"],
                    *key,
                    h["record_seq"],
                    h["record_seq"],
                    h["recv_mono_ns"],
                    h["recv_mono_ns"],
                    "public snapshot depth",
                ),
            )
        # Never extrapolate validity to the first invalid event, a timeout or session end.
        self.db.execute(
            "UPDATE intervals SET end_seq=?,end_mono=? WHERE id=? AND end_seq<?",
            (h["record_seq"], h["recv_mono_ns"], self.live[key], h["record_seq"]),
        )
        return self.live[key]


def require_window(db, session, boot, legs, start, end):
    """Guard for all return calculations. No merging adjacent intervals or omitting missing legs."""
    legs = list(legs)
    if not legs or end <= start or len(set(legs)) != len(legs):
        raise ValueError("invalid research window")
    ids = []
    for source, conn, token in legs:
        rows = db.execute(
            """SELECT id FROM intervals WHERE session=? AND boot=? AND source=?
           AND connection=? AND token=? AND start_mono<=? AND end_mono>=?""",
            (session, boot, source, conn, token, start, end),
        ).fetchall()
        if len(rows) != 1:
            raise ValueError("missing, ambiguous or interrupted interval")
        ids.append(rows[0][0])
    return ids
