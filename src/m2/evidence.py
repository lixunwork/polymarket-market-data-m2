"""Post-run point verification. No update to the online book, historical gate or P&L."""

import hashlib
import json
from .orderbook import levels
from .storage import canonical

FIELDS = "market asset_id timestamp hash bids asks min_order_size tick_size neg_risk last_trade_price".split()


def sdk_digest(data):
    # Official py-clob-client utilities.generate_orderbook_summary_hash field order.
    obj = {k: "" if k == "hash" else data[k] for k in FIELDS}
    return hashlib.sha1(
        json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def wire_digest(data):
    # JS SDK semantics for the observed string-valued payloads, preserving optional version.
    obj = dict(data, hash="")
    return hashlib.sha1(
        json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def fingerprint(bids, asks):
    def side(d):
        return [(str(p.normalize()), str(v.normalize())) for p, v in sorted(d.items())]

    return hashlib.sha256(canonical([side(bids), side(asks)])).hexdigest()


def compare_point(book, ref, token):
    if token != ref.get("asset_id"):
        return "asset_mismatch"
    if not book:
        return "outside_ws_universe"
    if book.state != "SYNCING":
        return book.state.lower()
    if not book.condition_id or ref.get("market") != book.condition_id:
        return "condition_mismatch"
    if not book.state_hash or not ref.get("hash"):
        return "missing_hash"
    t = book.exchange_timestamp_ms
    if t is None or not str(ref.get("timestamp", "")).isdigit():
        return "missing_time"
    if t != int(ref["timestamp"]):
        return "ws_newer" if t > int(ref["timestamp"]) else "rest_newer"
    if book.state_hash != ref["hash"]:
        return "hash_diff_same_time"
    return (
        "equal"
        if book.bids == levels(ref["bids"]) and book.asks == levels(ref["asks"])
        else "depth_mismatch"
    )


class RequestWindow:
    """Offline bounded join. Only states observed during one specific REST request.
    A gap, snapshot reset or reconnect bars the retrospective comparison.
    """

    def __init__(self, ob, token, book):
        self.ob = ob
        self.token = token
        self.ref = json.loads(ob.raw) if ob.status == 200 else {}
        self.epoch = book.candidate_interval_id if book else None
        self.conn = book.connection if book else None
        self.found = None
        self.mismatch = False
        self.broken = not self.epoch
        self.consider(book)

    def consider(self, b):
        if (
            not b
            or not self.epoch
            or b.candidate_interval_id != self.epoch
            or b.connection != self.conn
        ):
            self.broken = True
        if self.broken:
            return
        result = compare_point(b, self.ref, self.token)
        if result == "depth_mismatch":
            self.mismatch = True
        if result == "equal" and not self.found:
            self.found = (b.last_record_seq, fingerprint(b.bids, b.asks))

    def report(self, b):
        self.consider(b)
        ref = self.ref
        try:
            digest = sdk_digest(ref)
            sha = fingerprint(levels(ref["bids"]), levels(ref["asks"]))
        except (ValueError, TypeError, KeyError, ArithmeticError):
            digest = sha = None
        result = (
            compare_point(b, ref, self.token) if self.ob.status == 200 else "http_error"
        )
        matched = self.found if not self.broken and not self.mismatch else None
        return dict(
            token=self.token,
            condition=ref.get("market"),
            request_seq=self.ob.request_seq,
            response_seq=self.ob.header["record_seq"],
            status_seq=self.ob.metadata_seq,
            http=self.ob.status,
            connection=self.conn[1] if self.conn else None,
            response_connection=b.connection[1] if b and b.connection else None,
            at_response=result,
            ws_seq=b.last_record_seq if b else None,
            ws_ms=b.exchange_timestamp_ms if b else None,
            rest_ms=ref.get("timestamp"),
            ws_hash=b.state_hash if b else None,
            rest_hash=ref.get("hash"),
            version=ref.get("version"),
            wire_hash=wire_digest(ref),
            wire_hash_equal=wire_digest(ref) == ref.get("hash"),
            sdk_hash=digest,
            sdk_hash_equal=bool(digest and digest == ref.get("hash")),
            rest_sha256=sha,
            ws_sha256=(
                fingerprint(b.bids, b.asks) if b and b.state == "SYNCING" else None
            ),
            request_epoch=self.epoch,
            epoch_broken=self.broken,
            historical_ws_seq=matched[0] if matched else None,
            historical_ws_sha256=matched[1] if matched else None,
            conflict=self.mismatch,
            strict_valid=False,
        )
