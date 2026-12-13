"""Read-only L1 stream. Equivalent manifest checks without decoding the segment twice."""

import hashlib, io, json, os, time
from collections import Counter
from decimal import Decimal
from .storage import MAGIC, _regular, _parse_records
from .codec import COMPRESSED_MAGIC, COMPRESSED_HEADER, CODECS, MAX_STORED, unpack
from .admission import mirror

clock = time.monotonic_ns


def prepare(path, row):
    stats = Counter()
    t = clock()
    st = _regular(path)
    if st.st_size != row["size_bytes"] or st.st_size > MAX_STORED:
        raise ValueError("stored size")
    with path.open("rb") as f:
        data = f.read(MAX_STORED + 1)
    if len(data) != st.st_size or hashlib.sha256(data).hexdigest() != row["sha256"]:
        raise ValueError("segment hash")
    stats["read_hash_ns"] += clock() - t
    t = clock()
    if data.startswith(COMPRESSED_MAGIC):
        cid, size = COMPRESSED_HEADER.unpack_from(data, len(COMPRESSED_MAGIC))
        if CODECS.get(row["codec"]) != cid or row["logical_bytes"] != size:
            raise ValueError("manifest codec")
        data = unpack(data)
    elif (
        not data.startswith(MAGIC)
        or row["codec"] != "none"
        or row["logical_bytes"] not in (None, len(data))
    ):
        raise ValueError("segment codec")
    stats["decompress_ns"] += clock() - t
    return data, stats


def records(path, row, stats, ready=None):
    data, timings = ready.result() if ready else prepare(path, row)
    stats.update(timings)
    n = 0
    t = clock()
    for h, p in _parse_records(io.BytesIO(data)):
        if (
            h["session_id"] != row["session_id"]
            or h["record_seq"] != row["first_seq"] + n
        ):
            raise ValueError("segment sequence")
        stats["header_payload_hash_ns"] += clock() - t
        yield h, p
        n += 1
        t = clock()
    if n != row["count"] or row["first_seq"] + n - 1 != row["last_seq"]:
        raise ValueError("segment count")


class MirrorProof:
    """Induction only on a certified pair of immutable predecessor books.
    A single exact opposing replacement at the same mirrored level preserves
    every untouched level. Snapshots, missing parents, ambiguous decimals,
    single-leg updates and restarts always use the original full comparator.
    """

    def __init__(self):
        self.pairs = {}

    def check(self, a, b, poly, events, stats):
        previous = self.pairs.pop(a.token, None)
        if (
            previous
            and len(events) == 1
            and events[0]["event_type"] == "price_change"
            and len(events[0]["price_changes"]) == 2
        ):
            x, y = events[0]["price_changes"]
            if x["asset_id"] != a.token:
                x, y = y, x
            left, right, n = previous
            if (
                n < 127
                and poly.parents.get(a.token) is left
                and poly.parents.get(b.token) is right
                and x["asset_id"] == a.token
                and y["asset_id"] == b.token
                and x["side"] != y["side"]
                and a.connection == b.connection
                and a.connection == left.connection == right.connection
                and a.condition_id
                == b.condition_id
                == left.condition_id
                == right.condition_id
                and a.state == b.state == "SYNCING"
            ):
                p, q = Decimal(x["price"]), Decimal(y["price"])
                if (
                    min(p.as_tuple().exponent, q.as_tuple().exponent) >= -18
                    and p == 1 - q
                    and Decimal(x["size"]) == Decimal(y["size"])
                ):
                    self.pairs[a.token] = (a, b, n + 1)
                    stats["mirror_incremental"] += 1
                    return True
        stats["mirror_full"] += 1
        if mirror(a, b) is None:
            return False
        self.pairs[a.token] = (a, b, 0)
        return True


def sample(p, row, out, m):
    t = clock()
    n, stored, logical, since = m.execute(
        """select coalesce(sum(count),0),coalesce(sum(size_bytes),0),
       coalesce(sum(logical_bytes),0),min(data_fsync_mono_ns) from segments
       where rowid>? and status='COMMITTED'""",
        (row["rowid"],),
    ).fetchone()
    stats = dict(
        p.perf,
        session=p.session,
        worker=p.started,
        mono=t,
        seq=p.seq,
        n=row["count"],
        queued=n,
        queued_bytes=stored,
        queued_logical_bytes=logical,
        oldest_wait_ns=(
            max(0, t - since)
            if since and p.processor_boot == p.boot and p.started
            else None
        ),
        wal_bytes=(
            os.path.getsize(out / "l1.sqlite-wal")
            if (out / "l1.sqlite-wal").exists()
            else 0
        ),
        db_bytes=os.path.getsize(out / "l1.sqlite"),
    )
    with (out / "segments.jsonl").open("a") as f:
        f.write(json.dumps(stats, separators=(",", ":")) + "\n")
    return {
        k: stats[k]
        for k in ("queued", "queued_bytes", "oldest_wait_ns", "wal_bytes", "mono")
    }
