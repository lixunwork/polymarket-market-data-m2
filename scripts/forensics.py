"""Bounded post-run audit of one stopped session. No data from later rows informs admission."""

import argparse, collections, csv, gzip, json, sqlite3, contextlib
from pathlib import Path
from urllib.parse import urlsplit, parse_qs
from m2.audit import audit
from m2.codec import pack, unpack
from m2.evidence import RequestWindow
from m2.processor import Processor
from m2.rest_records import RestJoin
from m2.storage import manifest_read, read_records, Store
from m2.service import atomic

C = collections.Counter


def csvout(path, rows):
    if not rows:
        return
    with path.open("w", encoding="utf-8", newline="") as stream:
        w = csv.DictWriter(stream, list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def requests(raw, rows):
    join = RestJoin()
    result = {}
    for row in rows:
        for h, p in read_records(raw / "segments" / row["filename"]):
            ob = join.consume(h, p)
            if ob and urlsplit(ob.url).path == "/book":
                result[ob.request_seq] = (
                    ob,
                    parse_qs(urlsplit(ob.url).query)["token_id"][0],
                )
    return result


class Traffic:
    def __init__(self):
        self.stats = collections.defaultdict(C)
        self.chunks = collections.defaultdict(bytearray)
        self.known = {}
        self.joined = {}

    def member(self, d, now):
        k = d["cid"]
        self.known[k] = d["market"]
        self.stats[k]["observed_ns"] += 0
        if d["action"] == "join":
            self.joined[k] = now
        elif d["action"] == "exit":
            self.stats[k]["observed_ns"] += max(0, now - self.joined.pop(k))

    def flush(self, k):
        buf = self.chunks.pop(k, None)
        if not buf:
            return
        for codec in ["zstd1", "zstd3"]:
            compressed = pack(bytes(buf), codec)
            if unpack(compressed) != buf:
                raise ValueError("compression roundtrip")
            self.stats[k][codec] += len(compressed)

    def record(self, p, events):
        ids = {e.get("market") for e in events}
        k = next(iter(ids)) if len(ids) == 1 else None
        if k not in self.known:
            k = "_shared"
        s = self.stats[k]
        s["bytes"] += len(p)
        s["frames"] += 1
        s["max_bytes"] = max(s["max_bytes"], len(p))
        self.chunks[k].extend(p)
        if len(self.chunks[k]) >= 256 * 1024:
            self.flush(k)
        for e in events:
            cid = e.get("market")
            self.stats[cid if cid in self.known else "_shared"][e["event_type"]] += 1

    def report(self):
        result = []
        for k, s in sorted(self.stats.items()):
            self.flush(k)
            m = self.known.get(k, {})
            seconds = s["observed_ns"] / 1e9
            n = s["price_change"]
            result.append(
                dict(
                    condition=k,
                    slug=m.get("slug"),
                    pool=m.get("pool"),
                    seconds=round(seconds, 6),
                    activity=(
                        ("active" if n >= seconds else "quiet") if seconds else "shared"
                    ),
                    frames=s["frames"],
                    ws_bytes=s["bytes"],
                    mean_bytes=(
                        round(s["bytes"] / s["frames"], 3) if s["frames"] else None
                    ),
                    max_bytes=s["max_bytes"],
                    snapshots=s["book"],
                    changes=n,
                    changes_s=round(n / seconds, 5) if seconds else None,
                    trades=s["last_trade_price"],
                    zstd1_bytes=s["zstd1"],
                    zstd3_bytes=s["zstd3"],
                    zstd1_ratio=(
                        round(s["zstd1"] / s["bytes"], 6) if s["bytes"] else None
                    ),
                    zstd3_ratio=(
                        round(s["zstd3"] / s["bytes"], 6) if s["bytes"] else None
                    ),
                )
            )
        if self.joined:
            raise ValueError("missing exit")
        return result


class Trace(Processor):
    def __init__(self, db, req, out, errors):
        super().__init__(db)
        self.req = req
        self.out = out
        self.bad = errors
        self.pending = {}
        self.checklog = []
        self.traffic = Traffic()
        self.visits = {}
        self.epochs = []
        self.active = {}
        self.quotes = C()
        self.reasons = C()
        self.event_reasons = C()
        self.rest_attempts = {}
        self.control = []
        self.versions = C()
        self.schema = collections.defaultdict(set)
        self.fields = C()
        self.connections = {}
        self.ws_bytes = 0
        self.plans = []
        self.mismatches = []

    def state(self, t, h):
        b = self.poly.books.get(t)
        old = self.active.get(t)
        epoch = b.candidate_interval_id if b else None
        if old and old["id"] != epoch:
            old.update(
                stop_seq=self.seq,
                stop_mono=h["recv_mono_ns"],
                reason=b.reason if b else "absent",
            )
            self.reasons[old["reason"]] += 1
            del self.active[t]
        if epoch and t not in self.active:
            rec = dict(
                id=epoch,
                session=self.session,
                boot=self.boot,
                connection=b.connection[1],
                token=t,
                condition=b.condition_id,
                start_seq=self.seq,
                start_mono=h["recv_mono_ns"],
                stop_seq=None,
                stop_mono=None,
                reason=None,
                state="SYNCING",
                strict_valid=False,
            )
            self.epochs.append(rec)
            self.active[t] = rec

    def apply(self, h, p, row):
        kind = h["stream_type"]
        conn = h["connection_id"]
        seq = h["record_seq"]
        if seq in self.req:
            ob, t = self.req[seq]
            self.pending[ob.metadata_seq] = RequestWindow(ob, t, self.poly.books.get(t))
        change = self.count["mirror_mismatch"]
        super().apply(h, p, row)
        if kind in (
            "connection_attempt",
            "connection_open",
            "gap",
            "disconnect",
            "book_probe",
            "resync_requested",
            "alert",
            "incomplete_plan",
            "discovery_gap",
            "membership",
            "selection",
            "clock_observation",
            "unsubscribe_attempt",
            "unsubscribe_sent",
            "subscription_attempt",
            "subscription_sent",
        ):
            self.control.append(
                dict(
                    seq=seq,
                    utc=h["recv_utc_ns"],
                    mono=h["recv_mono_ns"],
                    conn=conn,
                    kind=kind,
                    body=json.loads(p),
                )
            )
        if kind == "rest_request":
            url = urlsplit(json.loads(p)["url"])
            if url.path == "/book":
                self.rest_attempts[conn] = dict(
                    token=parse_qs(url.query)["token_id"][0],
                    seq=seq,
                    utc=h["recv_utc_ns"],
                    complete=False,
                    status=None,
                    error=None,
                )
        if conn in self.rest_attempts and kind in ("rest_response_metadata", "gap"):
            entry = self.rest_attempts[conn]
            entry.update(
                status=json.loads(p).get("status"),
                complete=kind == "rest_response_metadata",
                error=json.loads(p).get("reason"),
            )
        if kind == "membership":
            self.traffic.member(json.loads(p), h["recv_mono_ns"])
        if kind == "selection":
            sel = json.loads(p)
            self.plans.append(
                dict(
                    seq=seq,
                    utc=h["recv_utc_ns"],
                    plan=sel["plan"],
                    missing=sel["missing_core"],
                    complete=sel["fetch_complete_within_limit"],
                    more_pages=sel["more_pages"],
                )
            )
        if h["source"] == "polymarket" and kind == "subscription_attempt":
            ids = json.loads(p)["assets_ids"]
            self.connections[conn] = dict(
                request_seq=seq,
                count=len(ids),
                sent=None,
                unsubscribe=None,
                closed=None,
                reason=None,
            )
            for t in ids:
                self.visits[conn, t] = dict(
                    connection=conn,
                    token=t,
                    condition=self.poly.fixed_conditions.get(t),
                    request=seq,
                    first_snapshot=None,
                    events=0,
                    rejected=0,
                    strict_valid_events=0,
                )
        if conn in self.connections:
            d = self.connections[conn]
            if kind == "subscription_sent":
                d["sent"] = seq
            if kind == "unsubscribe_sent":
                d["unsubscribe"] = seq
            if kind == "disconnect":
                d.update(closed=seq, reason=json.loads(p)["reason"])
        touched = set()
        if kind == "ws_message" and h["source"] == "polymarket":
            self.ws_bytes += len(p)
            obj = [] if p in (b"PING", b"PONG") else json.loads(p)
            events = obj if isinstance(obj, list) else [obj]
            self.traffic.record(p, events)
            error = self.poly.last_error
            mirror = self.count["mirror_mismatch"] > change
            bad_tokens = set()
            for e in events:
                name = e["event_type"]
                self.schema[name].update(e)
                if name == "book":
                    self.versions[str(e.get("version"))] += 1
                if name == "best_bid_ask":
                    self.quotes["standalone_no_version"] += 1
                if name == "price_change":
                    for u in e["price_changes"]:
                        self.schema["change_item"].update(u)
                if name not in ("book", "price_change"):
                    if e.get("asset_id"):
                        touched.add(e["asset_id"])
                    continue
                ids = {x["asset_id"] for x in e.get("price_changes", [e])}
                touched.update(ids)
                rejected = error or (
                    mirror
                    and any(
                        self.poly.books[t].reason == "mirror mismatch"
                        and self.poly.books[t].last_record_seq == seq
                        for t in ids
                    )
                )
                if rejected:
                    bad_tokens.update(ids)
                self.event_reasons[
                    error or ("mirror mismatch" if rejected else "unproven continuity")
                ] += 1
                for t in ids:
                    visit = self.visits.get((conn, t))
                    if visit:
                        visit["events"] += 1
                        if rejected:
                            visit["rejected"] += 1
                        if (
                            name == "book"
                            and (conn, t) in self.confirmed
                            and not visit["first_snapshot"]
                        ):
                            visit["first_snapshot"] = seq
            if error or mirror:
                self.bad.writerow(
                    [
                        seq,
                        conn,
                        error or "mirror mismatch",
                        " ".join(sorted(bad_tokens or touched)),
                    ]
                )
            checked = set()
            for e in reversed(events):
                if e["event_type"] != "price_change":
                    continue
                for t in {x["asset_id"] for x in e["price_changes"]}:
                    if t in checked:
                        self.quotes["superseded_in_frame"] += 1
                        continue
                    checked.add(t)
                    item = self.poly.quote_trace.get(t)
                    if item:
                        cause, actual, expected = item
                        self.quotes[cause] += 1
                        if cause == "mismatch":
                            self.mismatches.append(
                                dict(
                                    seq=seq,
                                    connection=conn,
                                    token=t,
                                    observed=str(actual),
                                    expected=str(expected),
                                )
                            )
                    else:
                        self.quotes[error or "missing_or_invalidated_quote"] += 1
            if not error and not mirror:
                for t in touched:
                    if (
                        t in self.poly.books
                        and self.poly.books[t].last_record_seq == seq
                    ):
                        self.state(t, h)
            else:
                for t in set(self.active) | touched:
                    self.state(t, h)
            for window in self.pending.values():
                if window.token in touched:
                    window.consider(self.poly.books.get(window.token))
        elif kind in (
            "membership",
            "gap",
            "disconnect",
            "connection_open",
            "subscription_attempt",
            "unsubscribe_attempt",
            "rest_response_metadata",
        ):
            for t in list(self.active):
                self.state(t, h)
        if seq in self.pending:
            win = self.pending.pop(seq)
            result = win.report(self.poly.books.get(win.token))
            result["legacy"] = self.poly.last_check["status"]
            self.checklog.append(result)

    def finish(self):
        q = self.report()
        if self.pending or self.active or len(self.checklog) != len(self.req):
            raise ValueError("unfinished diagnostic")
        if (
            sum(self.quotes.values()) != q["best"]["denominator"]
            or self.quotes["match"] != q["best"]["numerator"]
            or self.quotes["mismatch"] != q["best"]["failed"]
        ):
            raise ValueError(self.quotes)
        if (
            sum(bool(x["first_snapshot"]) for x in self.visits.values())
            != q["subscriptions"]["numerator"]
        ):
            raise ValueError("confirmation mismatch")
        bytoken = collections.defaultdict(C)
        for x in self.visits.values():
            s = bytoken[x["token"]]
            s["requests"] += 1
            s["confirmed"] += int(bool(x["first_snapshot"]))
            s["events"] += x["events"]
            s["rejected"] += x["rejected"]
        for market in self.traffic.known.values():
            for t in market["outcomes"]:
                bytoken[t]["planned"] = 1
        for x in self.rest_attempts.values():
            bytoken[x["token"]]["rest_attempts"] += 1
        for x in self.epochs:
            bytoken[x["token"]]["candidate_epochs"] += 1
        for x in self.checklog:
            s = bytoken[x["token"]]
            s["rest"] += 1
            s["aligned"] += int(x["at_response"] == "equal")
            s["same_epoch"] += int(x["historical_ws_seq"] is not None)
        valid = [
            dict(r)
            for r in self.db.execute(
                "select * from intervals where source='polymarket'"
            )
        ]
        if valid or q["strict_events"]["numerator"]:
            raise ValueError("unexpected Polymarket admission")
        tokens = [
            dict(
                token=t,
                condition=self.poly.fixed_conditions.get(t),
                **{
                    k: s[k]
                    for k in "planned rest_attempts requests confirmed events rejected candidate_epochs rest aligned same_epoch".split()
                },
                valid_intervals=0,
                valid_ns=0,
            )
            for t, s in sorted(bytoken.items())
        ]
        if (
            sum(self.event_reasons.values()) != q["strict_events"]["denominator"]
            or self.event_reasons["unproven continuity"]
            != q["strict_events"]["unchecked"]
        ):
            raise ValueError(self.event_reasons)
        markets = self.traffic.report()
        confirmed = collections.defaultdict(set)
        for x in self.visits.values():
            if x["first_snapshot"]:
                confirmed[x["condition"]].add(x["token"])
        for x in markets:
            k = x["condition"]
            x["confirmed_tokens"] = len(confirmed[k])
            if k in self.traffic.known and confirmed[k] != set(
                self.traffic.known[k]["outcomes"]
            ):
                x["activity"] = "unconfirmed"
        if sum(x["ws_bytes"] for x in markets) != self.ws_bytes:
            raise ValueError("byte allocation")
        for name, rows in [
            ("markets", markets),
            ("tokens", tokens),
            ("rest_attempts", list(self.rest_attempts.values())),
            ("requests", self.checklog),
            ("visits", self.visits.values()),
            ("candidates", self.epochs),
            ("quote_mismatch", self.mismatches),
        ]:
            csvout(self.out / (name + ".csv"), list(rows))
        atomic(self.out / "controls.json", self.control)
        atomic(self.out / "plans.json", self.plans)
        atomic(self.out / "quality.json", q)
        atomic(
            self.out / "summary.json",
            dict(
                session=self.session,
                boot=self.boot,
                quotes=dict(self.quotes),
                epoch_ends=dict(self.reasons),
                event_reasons=dict(self.event_reasons),
                valid=valid,
                strict="BLOCKED",
                wire_hash_equal=sum(x["wire_hash_equal"] for x in self.checklog),
                sdk_hash_equal=sum(x["sdk_hash_equal"] for x in self.checklog),
                at_response=dict(C(x["at_response"] for x in self.checklog)),
                same_epoch=sum(
                    x["historical_ws_seq"] is not None for x in self.checklog
                ),
                ws_bytes=self.ws_bytes,
                attempted_books=len(self.rest_attempts),
                attempted_ws=sum(
                    x["kind"] == "connection_attempt" for x in self.control
                ),
                opened_ws=sum(x["kind"] == "connection_open" for x in self.control),
                schema={k: sorted(v) for k, v in self.schema.items()},
                book_versions=dict(self.versions),
                connections=self.connections,
                unsubscribe_ack=None,
            ),
        )


def run(root, out):
    raw = root / "raw"
    out.mkdir(parents=True)
    check = audit(raw, full_verify=True)
    if (
        len(check["sessions"]) != 1
        or check["sessions"][0]["state"] != "CLOSED"
        or check["active_sessions"]
        or check["hash_checks"]["matched"] != check["manifest_committed"]
        or check["unindexed_artifacts"]
        or check["missing_committed_files"]
        or check["quarantined_segments"]
    ):
        raise ValueError("not a clean offline session")
    with contextlib.closing(manifest_read(raw)) as manifest:
        rows = list(manifest.execute("select rowid,* from segments order by rowid"))
    with (
        contextlib.closing(sqlite3.connect(":memory:")) as db,
        gzip.open(out / "failures.csv.gz", "wt", newline="") as f,
    ):
        db.row_factory = sqlite3.Row
        w = csv.writer(f)
        w.writerow(["seq", "connection", "reason", "affected_tokens"])
        trace = Trace(db, requests(raw, rows), out, w)
        for row in rows:
            trace.segment(raw, row)
        trace.finish()
        if trace.seq != check["sessions"][0]["recorded_receive_count"]:
            raise ValueError("tail")
        if (root / "quality.json").exists():
            old = json.loads((root / "quality.json").read_text())
            for k, v in trace.report().items():
                if k not in ("latency_ns", "resources") and v != old[k]:
                    raise ValueError(("quality mismatch", k))


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("session", type=Path)
    a.add_argument("out", type=Path)
    ns = a.parse_args()
    run(ns.session, ns.out)
