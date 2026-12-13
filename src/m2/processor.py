"""Independent L1 read-only tail. An immutable segment is the transaction and replay unit."""

import argparse
import collections
import contextlib
import fcntl
import json
import signal
import sqlite3
import time
import shutil
from pathlib import Path
from urllib.parse import urlsplit, parse_qs
from .storage import manifest_read, Store, _segment_path, read_records, canonical
from .orderbook import Book, Rebuilder
from .external import ExternalRebuilder, SOURCES
from .rest_records import RestJoin
from .admission import Intervals, mirror, admission
from . import checkpoint, timing
from .recorder import boot_id
from .trust import Trust, daily
from concurrent.futures import ThreadPoolExecutor
from . import l1perf
from .l1perf import clock
from .codec import pack, unpack
from .service import atomic, resources, log_to

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS frames(session TEXT,seq INTEGER,source TEXT,conn TEXT,kind TEXT,
  recv_ns INTEGER,recv_mono INTEGER,dequeued INTEGER,fsync_ns INTEGER,fsync_mono INTEGER,
  applied_ns INTEGER,applied_mono INTEGER,exchange_ms TEXT,offset_ns INTEGER,
  processing_ns INTEGER,accepted INTEGER,PRIMARY KEY(session,seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS history(session TEXT,seq INTEGER,observed_ns INTEGER,subject TEXT,
  kind TEXT,data TEXT,PRIMARY KEY(session,subject,kind,seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS restart(slot INTEGER PRIMARY KEY,version INTEGER,pos INTEGER,seg TEXT,digest TEXT,body BLOB);
CREATE TABLE IF NOT EXISTS done(id TEXT PRIMARY KEY,digest TEXT,session TEXT,last_seq INTEGER);
"""


def metric(ok, total, failed=0):
    if not 0 <= ok + failed <= total:
        raise ValueError((ok, total, failed))
    return dict(
        numerator=ok,
        denominator=total,
        failed=failed,
        unchecked=total - ok - failed,
        ratio=ok / total if total else None,
    )


def asof(db, session, subject, kind, seq, *, raw=None):
    row = db.execute(
        "SELECT observed_ns,data FROM history WHERE session=? AND subject=? AND kind=? AND seq<=? ORDER BY seq DESC LIMIT 1",
        (session, subject, kind, seq),
    ).fetchone()
    if not row:
        return None
    obj = json.loads(unpack(row[1]) if isinstance(row[1], bytes) else row[1])
    if "l0_control" in obj and kind in ("selection", "membership"):
        if raw is None:
            raise ValueError("compact control lookup requires L0")
        pos = obj["l0_control"]
        with contextlib.closing(manifest_read(raw)) as m:
            seg = m.execute(
                "select * from segments where session_id=? and first_seq<=? and last_seq>=? and status='COMMITTED'",
                (session, pos, pos),
            ).fetchone()
            if not seg or pos > seq:
                raise ValueError("missing control source")
            path = _segment_path(raw / "segments", seg["filename"])
            Store.validate(path, seg)
            for h, payload in read_records(path):
                if (
                    h["record_seq"] == pos
                    and h["stream_type"] == kind
                    and h["source"] == "m2_control"
                    and h["recv_utc_ns"] == row[0]
                ):
                    data = json.loads(payload)
                    if (data.get("cid") if kind == "membership" else "plan") == subject:
                        return row[0], data
            raise ValueError("control identity")
    if kind != "market" or "l0_response" not in obj:
        return row[0], obj
    if raw is None:
        raise ValueError("compact metadata lookup requires L0 root")
    pos = obj["l0_response"]
    with contextlib.closing(manifest_read(raw)) as manifest:
        segment = manifest.execute(
            "select * from segments where session_id=? and first_seq<=? and last_seq>=? and status='COMMITTED'",
            (session, pos, pos),
        ).fetchone()
        if not segment or pos > seq:
            raise ValueError("missing L0 reference")
        path = _segment_path(raw / "segments", segment["filename"])
        Store.validate(path, segment)
        for h, p in read_records(path):
            if h["record_seq"] != pos:
                continue
            if h["stream_type"] != "rest_response" or h["recv_utc_ns"] != row[0]:
                raise ValueError("metadata origin mismatch")
            obj = json.loads(p)
            for item in obj.get("events", obj.get("markets", [])):
                for market in item.get("markets", [item]):
                    if market.get("conditionId") == subject:
                        return row[0], dict(
                            market=market,
                            parent=(
                                {k: v for k, v in item.items() if k != "markets"}
                                if "markets" in item
                                else None
                            ),
                        )
    raise ValueError("L0 subject missing")


class Stats:
    def __init__(self):
        self.series = {}

    def add(self, k, v):
        if v is None:
            return
        x = self.series.setdefault(k, dict(n=0, total_ns=0, min_ns=v, max_ns=v))
        x.update(
            n=x["n"] + 1,
            total_ns=x["total_ns"] + v,
            min_ns=min(x["min_ns"], v),
            max_ns=max(x["max_ns"], v),
        )

    def report(self):
        return {
            k: dict(v, mean_ns=v["total_ns"] / v["n"]) for k, v in self.series.items()
        }


class Processor:
    def __init__(self, db, compact=False, follow=False):
        self.perf = collections.Counter()
        self.proof = l1perf.MirrorProof()
        self.backlog = {}
        self.processor_boot = boot_id()
        self.started = time.monotonic_ns() if follow else None
        self.times = []
        self.compact = compact
        self.trust = Trust(db, compact)
        db.executescript(SCHEMA + timing.SCHEMA)
        self.db = db
        self.gate = Intervals(db)
        self.ext = ExternalRebuilder(strict_bridge=True)
        self.poly = Rebuilder({}, managed=True)
        self.join = RestJoin()
        self.stats = Stats()
        self.errors = collections.Counter()
        self.count = collections.Counter()
        self.session = None
        self.seq = 0
        self.offset = None
        self.members = {}
        self.confirmed = set()
        self.last = None
        self.focus = set()
        self.checks = []
        self.example = {}
        self.requests = set()
        self.repair_clock = 0
        self.waiting = {}
        self.boot = None

    def history(self, h, subject, kind, data, observed=None):
        if self.compact and kind in ("selection", "membership"):
            data = dict(l0_control=h["record_seq"])
        self.db.execute(
            "INSERT OR IGNORE INTO history VALUES(?,?,?,?,?,?)",
            (
                self.session,
                self.seq,
                observed or h["recv_utc_ns"],
                subject,
                kind,
                (
                    pack(canonical(data), "zstd1")
                    if self.compact
                    else canonical(data).decode()
                ),
            ),
        )

    def metadata(self, h, ob):
        if ob.status != 200 or h["source"] != "polymarket":
            return
        u = urlsplit(ob.url)
        data = json.loads(ob.raw)
        ns = ob.header["recv_utc_ns"]
        if u.path in ("/events/keyset", "/markets/keyset"):
            for item in data.get("events", data.get("markets", [])):
                for m in item.get("markets", [item]):
                    if m.get("conditionId"):
                        self.history(
                            h,
                            m["conditionId"],
                            "market",
                            (
                                dict(l0_response=ob.header["record_seq"])
                                if self.compact
                                else dict(
                                    market=m,
                                    parent=(
                                        {
                                            k: v
                                            for k, v in item.items()
                                            if k != "markets"
                                        }
                                        if "markets" in item
                                        else None
                                    ),
                                )
                            ),
                            ns,
                        )
        else:
            token = parse_qs(u.query)["token_id"][0]
            if u.path == "/book":
                data = {k: v for k, v in data.items() if k not in ("bids", "asks")}
            self.history(h, token, u.path, data, ns)

    def membership(self, h, d):
        cid = d["cid"]
        m = d["market"]
        self.history(h, cid, "membership", d)
        if d["action"] == "exit":
            self.trust.cut("membership exit", "polymarket", tokens=set(m["outcomes"]))
            self.members.pop(cid, None)
            for t in m["outcomes"]:
                if t in self.poly.books:
                    book = self.poly.books[t]
                    book.invalidate("left selection", "DISCONNECTED")
                    book.bids.clear()
                    book.asks.clear()
            return
        for token, outcome in m["outcomes"].items():
            b = self.poly.books.setdefault(token, Book(token, outcome))
            if (
                b.outcome != outcome
                or self.poly.fixed_conditions.setdefault(token, cid) != cid
            ):
                raise ValueError("remapped outcome")
        self.members[cid] = m

    def poly_frame(self, h, p, ok):
        if p in (b"PING", b"PONG"):
            return []
        try:
            events = self.poly.events
            if events is None or any(
                isinstance(e, dict)
                and e.get("event_type")
                in ("last_trade_price", "tick_size_change", "market_resolved")
                for e in events
            ):
                data = json.loads(p)
                events = data if isinstance(data, list) else [data]
            times = []
            seen = set()
            conn = h["connection_id"]
            for e in events:
                kind = e["event_type"]
                self.count[kind] += 1
                if "timestamp" in e:
                    times.append(int(e["timestamp"]))
                if kind in ("book", "price_change"):
                    self.count["eligible_events"] += 1
                    ids = [x["asset_id"] for x in e.get("price_changes", [e])]
                    if (
                        ok
                        and ids
                        and all(
                            self.poly.books[t].interval_id
                            and admission(self.poly.books[t]) == "VALID"
                            for t in ids
                        )
                    ):
                        self.count["strict_events"] += 1
                    if ok:
                        self.count["candidate_events"] += 1
                if kind == "price_change":
                    self.count["quote_opportunities"] += len(e["price_changes"])
                if kind == "best_bid_ask":
                    self.count["quote_opportunities"] += 1
                if kind in ("tick_size_change", "last_trade_price", "market_resolved"):
                    self.history(
                        h, e.get("asset_id", e.get("market", "unknown")), kind, e
                    )
                if not ok:
                    continue
                if kind == "book" and e["asset_id"] in self.poly.subscriptions.get(
                    (self.session, conn), set()
                ):
                    pair = (conn, e["asset_id"])
                    if pair not in self.confirmed:
                        self.trust.bump("snapshots")
                        if conn in self.waiting:
                            self.waiting[conn][1].discard(pair[1])
                        self.confirmed.add(pair)
                        self.count["confirmed"] += 1
                        self.history(
                            h,
                            pair[1],
                            "snapshot_confirmation",
                            dict(conn=conn, market=e.get("market")),
                        )
                if kind in ("price_change", "book"):
                    seen.add(e.get("market"))
            for cid in seen:
                if cid not in self.members:
                    continue
                for token in self.members[cid]["outcomes"]:
                    b = self.poly.books[token]
                    b.interval_id = self.gate.step(h, "polymarket", conn, token, b)
                a, b = [self.poly.books[t] for t in self.members[cid]["outcomes"]]
                if a.outcome.lower() in ("down", "no"):
                    a, b = b, a
                if a.outcome.lower() not in ("up", "yes"):
                    continue
                if a.last_record_seq != self.seq or b.last_record_seq != self.seq:
                    continue
                try:
                    tick = clock()
                    passed = self.proof.check(a, b, self.poly, events, self.perf)
                    self.perf["mirror_ns"] += clock() - tick
                    if passed:
                        self.count["dedup_pairs"] += 1
                except ValueError:
                    self.count["mirror_mismatch"] += 1
                    a.invalidate("mirror mismatch")
                    b.invalidate("mirror mismatch")
                    self.count["candidate_events"] -= sum(
                        e.get("market") == cid
                        and e["event_type"] in ("price_change", "book")
                        for e in events
                    )
                    self.requests.add(conn)
                    continue
                if (
                    "price_change" not in self.example
                    and events[0]["event_type"] == "price_change"
                ):
                    self.example["price_change"] = dict(
                        seq=self.seq,
                        market=cid,
                        asset=a.token,
                        connection=conn,
                        bid_ask=list(map(str, a.best())),
                        sizes=[len(a.bids), len(a.asks)],
                        state=admission(a),
                        hash=a.state_hash,
                        candidate=a.candidate_interval_id,
                    )
            tick = clock()
            self.trust.poly(self, h, events, ok)
            self.perf["grading_ns"] += clock() - tick
            for e in events:
                if e["event_type"] in ("tick_size_change", "market_resolved"):
                    self.trust.cut(
                        e["event_type"],
                        "polymarket",
                        conn,
                        set(e.get("assets_ids", [e.get("asset_id")])),
                    )
            if not ok:
                for key in list(self.trust.live):
                    if (
                        key[:2] == ("polymarket", conn)
                        and self.trust.live[key][9] == "B"
                    ):
                        b = self.poly.books.get(key[2])
                        if not b or b.state != "SYNCING":
                            self.trust.close(key, "invalidated frame")
            return times
        except (ValueError, KeyError, TypeError, AttributeError):
            self.trust.cut("malformed frame", "polymarket", h["connection_id"])
            self.count["malformed"] += 1
            return []

    def apply(self, h, p, row):
        request = (
            json.loads(p)
            if h["stream_type"] in ("subscription_attempt", "unsubscribe_attempt")
            else None
        )
        start = time.monotonic_ns()
        source, kind, conn = h["source"], h["stream_type"], h["connection_id"]
        now = h["recv_mono_ns"]
        times = []
        ok = None
        self.trust.start(h)
        if self.session != h["session_id"]:
            self.trust.cut("session changed")
            self.session = h["session_id"]
            self.seq = 0
            self.offset = None
            self.last = None
            self.boot = h["boot_id"]
            self.members.clear()
            self.focus.clear()
            self.confirmed.clear()
            self.gate.live.clear()
            self.requests.clear()
            self.poly.subscriptions.clear()
            self.waiting.clear()
        if h["record_seq"] != self.seq + 1 or h["boot_id"] != self.boot:
            raise ValueError("session discontinuity")
        self.seq += 1
        if self.last is not None:
            delta = max(0, now - self.last)
            self.count["planned_condition_ns"] += len(self.members) * delta
            if self.focus:
                self.count["joint_planned_ns"] += delta
            if any(k[0] == "polymarket" for k in self.gate.live):
                qualified = {
                    m["slug"]
                    for m in self.members.values()
                    if all(self.poly.books[t].interval_id for t in m["outcomes"])
                }
                self.count["valid_condition_ns"] += len(qualified) * delta
                if self.focus and self.focus <= qualified:
                    self.count["valid_joint_ns"] += delta
        self.last = max(self.last or now, now)
        if source == "m2_control":
            d = json.loads(p)
            if kind == "membership":
                self.membership(h, d)
            if kind == "selection":
                self.focus = {
                    m["slug"] for m in d["members"].values() if m["pool"] in ("A", "B")
                } | set(d["missing_core"])
                self.count["missing_core_observations"] += len(d["missing_core"])
                self.history(h, "plan", kind, d)
            if kind == "clock_observation":
                self.offset = d["ntp_offset_ns"]
                self.history(h, "clock", kind, d)
        if kind in (
            "connection_open",
            "disconnect",
            "subscription_attempt",
            "unsubscribe_sent",
            "subscription_sent",
            "gap",
        ):
            self.count[source + "_" + kind] += 1
            if kind == "subscription_attempt":
                self.count["requested"] += len(request["assets_ids"])
            if kind == "disconnect":
                self.requests.discard(conn)
                self.confirmed = {pair for pair in self.confirmed if pair[0] != conn}
        ob = self.join.consume(h, p)
        if ob:
            try:
                self.metadata(h, ob)
            except (ValueError, TypeError, KeyError, AttributeError):
                self.count["metadata_rejected"] += 1
        if kind in ("disconnect", "gap", "connection_open"):
            self.trust.cut(
                kind,
                source,
                None if source in SOURCES and kind == "connection_open" else conn,
            )
        if source == "polymarket":
            if kind in ("subscription_attempt", "unsubscribe_attempt"):
                self.trust.cut(kind, source, conn, set(request["assets_ids"]))
            if (
                kind == "ws_message"
                and h["frame_seq"] != self.poly.frames.get((self.session, conn), 0) + 1
            ):
                self.trust.cut("local frame sequence gap", source, conn)
        tick = clock()
        ok = self.poly.apply(h, p, request)
        elapsed = clock() - tick
        self.perf["decode_book_ns"] += elapsed
        self.perf["ws_parse_ns"] += self.poly.parse_ns
        self.perf["apply_check_ns"] += elapsed - self.poly.parse_ns
        for conflict in self.poly.conflicts:
            self.trust.quarantine(h, conflict)
        if self.poly.last_check:
            check = self.poly.last_check
            self.trust.bump("full_depth." + check["status"])
            if check["status"] != "UNALIGNED":
                self.history(h, check["token"], "depth_check", check)
                if len(self.checks) < 4:
                    self.checks.append(check)
                if check["status"] == "MISMATCH":
                    self.trust.cut(
                        "independent full-depth mismatch",
                        source,
                        tokens={check["token"]},
                    )
                    self.requests.add(self.poly.books[check["token"]].connection[1])
        if source == "polymarket" and kind == "subscription_attempt":
            req = request
            self.trust.bump("requested_tokens", len(req["assets_ids"]))
            added = set(req["assets_ids"])
            if req.get("operation") == "subscribe" and conn in self.waiting:
                since, pending = self.waiting[conn]
                self.waiting[conn] = (since if pending else now, pending | added)
            else:
                self.waiting[conn] = (now, added)
            self.confirmed.difference_update({(conn, t) for t in added})
        if source == "polymarket" and kind == "unsubscribe_attempt":
            removed = set(request["assets_ids"])
            self.confirmed.difference_update({(conn, t) for t in removed})
            if conn in self.waiting:
                self.waiting[conn][1].difference_update(removed)
        if source == "polymarket" and kind == "disconnect":
            self.waiting.pop(conn, None)
        self.repair_clock = now
        for key, (since, pending) in self.waiting.items():
            if pending and now - since > 15_000_000_000:
                self.requests.add(key)
        if source == "polymarket" and kind == "ws_message":
            if ok is False:
                self.errors[self.poly.last_error] += 1
                self.requests.add(conn)
            prev = self.count["eligible_events"]
            marked = sum(self.trust.totals.get("polymarket." + k, 0) for k in "ABC")
            times = self.poly_frame(h, p, ok)
            lost = (
                self.count["eligible_events"]
                - prev
                - (
                    sum(self.trust.totals.get("polymarket." + k, 0) for k in "ABC")
                    - marked
                )
            )
            for cause, _, _ in self.poly.quote_trace.values():
                self.trust.bump("quote." + cause)
            if lost < 0:
                raise ValueError("grade accounting")
            if lost:
                self.trust.bump("polymarket.C", lost)
        before = self.ext.counters["rejected"]
        old_ids = (
            {sym: b.last for (s, sym), b in self.ext.books.items() if s == source}
            if source in SOURCES
            else {}
        )
        event = self.ext.apply(h, p)
        if source in SOURCES:
            if kind == "ws_message":
                ok = self.ext.counters["rejected"] == before
                if event:
                    self.count[source + "_" + event["event_type"]] += 1
                    self.trust.bump(
                        source + "." + event["symbol"] + "." + event["event_type"]
                    )
                    times = (
                        [event["exchange_event_ms"]]
                        if event["exchange_event_ms"] is not None
                        else []
                    )
                    if not self.compact:
                        self.history(
                            h,
                            event["symbol"],
                            source + "/" + event["event_type"],
                            event,
                        )
            if kind == "connection_open":
                for key in tuple(self.gate.live):
                    if key[0] == source:
                        self.gate.live.pop(key)
            for (s, symbol), book in self.ext.books.items():
                if source != s:
                    continue
                active = self.ext.connections.get(s, (None,))[0]
                if kind in ("disconnect", "gap", "connection_open"):
                    self.gate.live.pop((s, conn, symbol), None)
                if active and (
                    not book.bridged
                    or (
                        event
                        and event["event_type"] == "depthUpdate"
                        and event["symbol"] == symbol
                    )
                    or (
                        ob
                        and parse_qs(urlsplit(ob.url).query).get("symbol") == [symbol]
                    )
                ):
                    if (
                        event
                        and book.bridged
                        and old_ids[symbol] is not None
                        and book.last == old_ids[symbol]
                        and event["raw"].get("u", -1) <= book.last
                    ):
                        self.trust.bump(s + ".nonadvancing")
                        continue
                    ident = self.gate.step(h, s, active, symbol, book)
                    if (
                        event
                        and event["event_type"] == "depthUpdate"
                        and event["symbol"] == symbol
                    ):
                        self.trust.external(h, s, active, symbol, book)
                    elif not book.bridged:
                        self.trust.cut(book.state, s, active, {symbol})
                    if ob or book.state == "POLLUTED":
                        self.history(
                            h,
                            symbol,
                            s + "/depth_status",
                            dict(
                                conn=active,
                                update_id=book.last,
                                checked_id=book.checked_id,
                                bridged=book.bridged,
                                interval_id=ident,
                                state=book.state,
                                after_gap=self.ext.after_gap.get((s, symbol)),
                                request_seq=ob.request_seq if ob else None,
                            ),
                        )
        applied = time.time_ns()
        end = time.monotonic_ns()
        mode = (
            0
            if self.started is None
            else (
                3
                if self.boot != self.processor_boot
                else (1 if now < self.started else 2)
            )
        )
        self.times.append(
            (applied, end, end - start, -1 if ok is None else int(ok), mode)
        )
        self.stats.add("processing", end - start)
        self.stats.add("receive_to_fsync", row["data_fsync_mono_ns"] - now)
        q = h.get("dequeued_mono_ns")
        if q is not None:
            self.stats.add("queue", q - now)
            self.stats.add("dequeue_to_fsync", row["data_fsync_mono_ns"] - q)
        if kind == "ws_message":
            for t in times:
                lag = h["recv_utc_ns"] - t * 10**6
                self.stats.add(source + "_receive_minus_event_unadjusted", lag)
                if self.offset is not None:
                    self.stats.add(
                        source + "_offset_adjusted_event_age", lag - self.offset
                    )
        if not self.compact:
            self.db.execute(
                "INSERT OR IGNORE INTO frames VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.session,
                    self.seq,
                    source,
                    conn,
                    kind,
                    h["recv_utc_ns"],
                    now,
                    q,
                    row["data_fsync_utc_ns"],
                    row["data_fsync_mono_ns"],
                    applied,
                    end,
                    json.dumps(times),
                    self.offset,
                    end - start,
                    ok,
                ),
            )
        self.count["records"] += 1

    def commit_batch(self, root, batch, prefetch):
        """One atomic restart cursor. Per-segment timing and trust rows stay separate."""
        self.perf.clear()
        start = clock()
        ready = None
        with self.db:
            for i, row in enumerate(batch):
                if row["status"] != "COMMITTED":
                    raise ValueError("noncommitted segment")
                path = _segment_path(root / "segments", row["filename"])
                future = None
                if i + 1 < len(batch):
                    nxt = batch[i + 1]
                    future = prefetch.submit(
                        l1perf.prepare,
                        _segment_path(root / "segments", nxt["filename"]),
                        nxt,
                    )
                for h, payload in l1perf.records(path, row, self.perf, ready):
                    self.apply(h, payload, row)
                ready = future
                tick = clock()
                self.trust.flush(row)
                timing.save(self, row)
                self.db.execute(
                    "INSERT INTO done VALUES(?,?,?,?)",
                    (
                        row["segment_id"],
                        row["sha256"],
                        row["session_id"],
                        row["last_seq"],
                    ),
                )
                self.perf["trust_timing_ns"] += clock() - tick
            tick = clock()
            checkpoint.save(self, batch[-1])
            self.perf["restart_ns"] = clock() - tick
            self.perf["flush_checkpoint_ns"] = (
                self.perf["trust_timing_ns"] + self.perf["restart_ns"]
            )
            tick = clock()
        self.perf["commit_ns"] = clock() - tick
        self.perf["total_ns"] = clock() - start
        self.perf["segments_in_commit"] = len(batch)

    def report(self):
        c = self.count
        r = self.poly.counters
        b = r["best_compared"]
        bad = r["best_mismatched"]
        return dict(
            grades=self.trust.totals,
            scope="derived diagnostic, no research release",
            resources=resources(),
            counts=dict(c),
            counters=r,
            frame_errors=dict(self.errors),
            latency_ns=self.stats.report(),
            external=self.ext.summary(),
            strict_events=metric(
                c["strict_events"],
                c["eligible_events"],
                c["eligible_events"] - c["candidate_events"],
            ),
            condition_time_ns=metric(
                c["valid_condition_ns"], c["planned_condition_ns"]
            ),
            joint_focus_ns=metric(c["valid_joint_ns"], c["joint_planned_ns"]),
            subscriptions=metric(c["confirmed"], c["requested"]),
            same_ms_standalone_diagnostic=metric(
                r["standalone_same_ms"] - r["standalone_same_ms_different"],
                r["best_unaligned"],
                r["standalone_same_ms_different"],
            ),
            best=metric(b - bad, c["quote_opportunities"], bad),
            best_compared_only=metric(b - bad, b, bad),
            full_depth=metric(
                r["recorded_depth_matched"],
                r["recorded_depth_aligned"] + r["recorded_depth_unaligned"],
                r["full_depth_mismatched"],
            ),
            examples=self.example,
            depth_evidence=self.checks,
            qualification="Polymarket BLOCKED: no native continuity proof. Binance only sequence and independently checked public depth.",
            network="event age includes upstream processing, clock error and network; one-way transit unavailable",
            settlement="BLOCKED",
            trial="pending",
        )


def repair_hints(p):
    """Target only damaged active tokens. Never reset a pending fresh request early."""
    result = {}
    for (session, conn), assets in p.poly.subscriptions.items():
        if session != p.session:
            continue
        since, pending = p.waiting.get(conn, (None, set()))
        ids = set()
        for t in assets:
            if t in pending:
                if (
                    p.last is not None
                    and conn in p.requests
                    and since is not None
                    and p.repair_clock - since > 15_000_000_000
                ):
                    ids.add(t)
                continue
            b = p.poly.books.get(t)
            if not b or b.connection != (session, conn):
                continue
            r = p.trust.live.get(("polymarket", conn, t))
            if b.state == "POLLUTED" or (
                b.state == "SYNCING"
                and b.bids
                and b.asks
                and r
                and r[9] == "C"
                and r[10] == "fresh snapshot required"
            ):
                ids.add(t)
        if ids:
            result[conn] = sorted(ids)
    return result


def batches(rows):
    # Never wait to fill a batch. Bound crash rollback and SQLite lock duration.
    group = []
    n = size = 0
    for r in rows:
        logical = r["logical_bytes"] or r["size_bytes"]
        if group and (
            len(group) >= 4
            or group[0]["session_id"] != r["session_id"]
            or n + r["count"] > 2000
            or size + logical > 8 * 1024**2
            or r["status"] != "COMMITTED"
            or group[-1]["status"] != "COMMITTED"
        ):
            yield group
            group = []
            n = size = 0
        group.append(r)
        n += r["count"]
        size += logical
    if group:
        yield group


def process(raw, out, follow=False, stop=lambda: False, compact=False):
    out.mkdir(parents=True, exist_ok=True)
    with (
        ThreadPoolExecutor(max_workers=1) as prefetch,
        open(out / "l1.lock", "a") as lock,
        contextlib.closing(sqlite3.connect(out / "l1.sqlite")) as db,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        p = Processor(db, compact, follow)
        last_daily = 0
        last = 0
        # Refuse to mix different raw datasets in one derived ledger.
        if (raw / "manifest.sqlite").exists():
            with contextlib.closing(manifest_read(raw)) as m:
                for sid, digest in db.execute("SELECT id,digest FROM done"):
                    old = m.execute(
                        "SELECT sha256,status FROM segments WHERE segment_id=?", (sid,)
                    ).fetchone()
                    if not old or old[0] != digest or old[1] != "COMMITTED":
                        raise ValueError("derived root does not match raw data")
                last = checkpoint.restore(p, m)
                if (
                    last != db.execute("select count(*) from done").fetchone()[0]
                    or last != db.execute("select count(*) from timings").fetchone()[0]
                ):
                    raise ValueError("incomplete checkpoint or timing ledger")
        while not stop():
            if not (raw / "manifest.sqlite").exists():
                if follow:
                    time.sleep(0.3)
                    continue
                raise FileNotFoundError(raw)
            with contextlib.closing(manifest_read(raw)) as m:
                rows = m.execute(
                    "SELECT rowid,* FROM segments WHERE rowid>? ORDER BY rowid LIMIT ?",
                    (last, 4 if follow else 32),
                ).fetchall()
            for group in batches(rows):
                row = group[-1]
                if row["status"] == "PREPARED" and follow:
                    time.sleep(0.1)
                    break
                if shutil.disk_usage(out).free < 30 * 1024**3 + 64 * 1024**2:
                    raise OSError("L1 disk safety reserve")
                p.commit_batch(raw, group, prefetch)
                last = row["rowid"]
                if follow or (out / ".profile").exists():
                    with contextlib.closing(manifest_read(raw)) as snapshot:
                        sample = dict(row)
                        sample["count"] = sum(x["count"] for x in group)
                        p.backlog = l1perf.sample(p, sample, out, snapshot)
                if stop():
                    break
            report = p.report()
            atomic(out / "quality.json", report)
            if not follow or time.monotonic() - last_daily >= 60 or stop():
                atomic(
                    out / "daily.json",
                    dict(utc=daily(db), partial=True, strict_release=False),
                )
                last_daily = time.monotonic()
            if follow:
                # An organically restored snapshot cancels stale refresh requests.
                repairs = repair_hints(p)
                p.requests.intersection_update(repairs)
                planned = {t for m in p.members.values() for t in m["outcomes"]}
                acknowledged = {
                    t
                    for conn, t in p.confirmed
                    if t in p.poly.subscriptions.get((p.session, conn), set())
                }
                atomic(
                    out / "l1.json",
                    dict(
                        resources(),
                        last=last,
                        backlog=p.backlog,
                        damaged=repairs,
                        session=p.session,
                        resync=sorted(repairs),
                        snapshots={
                            c: sorted(
                                t for k, t in p.confirmed if k == c and t in assets
                            )
                            for (_, c), assets in p.poly.subscriptions.items()
                        },
                        planned_tokens=len(planned),
                        missing_snapshots=len(planned - acknowledged),
                        pending_snapshots=sum(
                            len(tokens) for _, tokens in p.waiting.values()
                        ),
                        polluted=sum(
                            b.state == "POLLUTED" for b in p.poly.books.values()
                        ),
                        strict_events=report["strict_events"],
                        grades=p.trust.totals,
                        quote_checks=report["best_compared_only"],
                        rest_checks=report["full_depth"],
                        seq=p.seq,
                    ),
                )
            if not follow and len(rows) < 32:
                break
            if not rows:
                time.sleep(0.025 if follow else 0.08)
        atomic(
            out / "daily.json", dict(utc=daily(db), partial=True, strict_release=False)
        )
        return p.report()


def main():
    a = argparse.ArgumentParser()
    a.add_argument("raw", type=Path)
    a.add_argument("out", type=Path)
    a.add_argument("--follow", action="store_true")
    a.add_argument("--compact", action="store_true")
    args = a.parse_args()
    log_to(args.out, "l1")
    done = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: done.append(True))
    print(
        json.dumps(
            process(args.raw, args.out, args.follow, lambda: bool(done), args.compact),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
