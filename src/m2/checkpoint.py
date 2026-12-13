"""Versioned L1 restart state. Only data primitives and the known Book type are decoded."""

import base64
import hashlib
import json
from decimal import Decimal
from .codec import pack, unpack
from .orderbook import Book
from .storage import canonical

VERSION = 4


def encode(x):
    if isinstance(x, Book):
        # Price and size are already validated exact Decimals. Preserve order and scale.
        attrs = {k: v for k, v in vars(x).items() if k not in ("bids", "asks")}
        return [
            "book2",
            [
                encode(attrs),
                *[
                    [[str(k), str(q)] for k, q in side.items()]
                    for side in (x.bids, x.asks)
                ],
            ],
        ]
    if isinstance(x, dict):
        return ["map", [[encode(k), encode(v)] for k, v in x.items()]]
    if isinstance(x, bytes):
        return ["bytes", base64.b64encode(x).decode()]
    if isinstance(x, Decimal):
        return ["decimal", str(x)]
    if isinstance(x, (tuple, set, list)):
        return [type(x).__name__, [encode(y) for y in x]]
    if x is None or isinstance(x, (str, float, bool, int)):
        return x
    raise TypeError(type(x))


def decode(x):
    if not isinstance(x, list):
        return x
    tag, val = x
    if tag == "book2":
        a, b, c = val

        def ladder(items):
            return {Decimal(k): Decimal(q) for k, q in items}

        return Book(**decode(a), bids=ladder(b), asks=ladder(c))
    if tag == "book":
        return Book(**decode(val))
    if tag == "map":
        return {decode(k): decode(v) for k, v in val}
    if tag == "decimal":
        return Decimal(val)
    if tag == "bytes":
        return base64.b64decode(val, validate=True)
    return {"list": list, "tuple": tuple, "set": set}[tag](decode(y) for y in val)


def fields(p):
    return {
        "processor": (
            p,
            "session boot seq last offset focus members confirmed checks example requests waiting",
        ),
        "trust": (p.trust, "live totals"),
        "stats": (p.stats, "series"),
        "intervals": (p.gate, "live"),
        "poly": (
            p.poly,
            "books fixed_conditions subscriptions session last_seq frames counters",
        ),
        "external": (
            p.ext,
            "comparisons mismatches unaligned session last_seq connections frames counters after_gap",
        ),
        **{
            f"join{i}": (j, "pending bytes session errors")
            for i, j in enumerate((p.join, p.ext.join, p.poly.rest))
        },
        **{
            f"{src}/{sym}": (
                b,
                "state bids asks pending pending_bytes last bridged checked_id",
            )
            for (src, sym), b in p.ext.books.items()
        },
    }


def save(p, row):
    data = {
        name: {k: getattr(obj, k) for k in names.split()}
        for name, (obj, names) in fields(p).items()
    }
    data.update(count=p.count, errors=p.errors)
    blob = pack(canonical(encode(data)), "zstd1")
    p.db.execute(
        "INSERT OR REPLACE INTO restart VALUES(1,?,?,?,?,?)",
        (
            VERSION,
            row["rowid"],
            row["segment_id"],
            hashlib.sha256(blob).hexdigest(),
            blob,
        ),
    )


def restore(p, manifest):
    r = p.db.execute(
        "SELECT version,pos,seg,digest,body FROM restart WHERE slot=1"
    ).fetchone()
    if not r:
        return 0
    version, pos, sid, digest, blob = r
    if version != VERSION or hashlib.sha256(blob).hexdigest() != digest:
        raise ValueError("restart state corrupt or incompatible, rebuild L1")
    row = manifest.execute("SELECT * FROM segments WHERE rowid=?", (pos,)).fetchone()
    if not row or row["segment_id"] != sid or row["status"] != "COMMITTED":
        raise ValueError("checkpoint origin mismatch")
    data = decode(json.loads(unpack(blob)))
    for name, (obj, names) in fields(p).items():
        for k in names.split():
            setattr(obj, k, data[name][k])
    if p.session != row["session_id"] or p.seq != row["last_seq"]:
        raise ValueError("checkpoint cursor mismatch")
    p.errors.update(data["errors"])
    p.count.update(data["count"])
    return pos
