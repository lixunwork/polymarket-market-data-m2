from contextlib import closing
import hashlib, json, sqlite3, unittest, tempfile
from pathlib import Path
from types import SimpleNamespace
from m2.admission import Intervals, admission, require_window
from m2.external import DepthBook, ExternalRebuilder
from m2.evidence import RequestWindow, wire_digest, sdk_digest
from m2.orderbook import Book, levels
from m2.service import Runtime
from m2.monitor import check
from m2.recorder import Recorder
from m2.storage import replay
from m2.processor import process
from test_core import ws, msg, book, delta, change


class Fourth(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.raw = self.base / "raw"

    def point(self):
        d = dict(
            market="M",
            asset_id="1",
            timestamp="1000",
            hash="",
            bids=[dict(price="0.4", size="12")],
            asks=[dict(price="0.6", size="9")],
            min_order_size="5",
            tick_size="0.01",
            neg_risk=False,
            last_trade_price="0.5",
            version="v2",
        )
        d["hash"] = wire_digest(d)
        b = Book(
            "1",
            "Yes",
            bids=levels(d["bids"]),
            asks=levels(d["asks"]),
            state="SYNCING",
            candidate_interval_id="a",
            connection=("s", "c"),
            condition_id="M",
            exchange_timestamp_ms=1000,
            last_record_seq=2,
            state_hash=d["hash"],
        )
        ob = SimpleNamespace(
            raw=msg(d),
            status=200,
            header={"record_seq": 4},
            request_seq=3,
            metadata_seq=5,
        )
        return b, ob

    def test_version_sensitive_digest(self):
        b, ob = self.point()
        d = json.loads(ob.raw)
        self.assertNotEqual(sdk_digest(d), wire_digest(d))
        del d["version"]
        self.assertEqual(sdk_digest(d), wire_digest(d))

    def test_retrospective_join_never_upgrades(self):
        b, ob = self.point()
        win = RequestWindow(ob, "1", b)
        b.exchange_timestamp_ms += 1
        r = win.report(b)
        self.assertEqual(r["historical_ws_seq"], 2)
        self.assertEqual(r["at_response"], "ws_newer")
        self.assertFalse(r["strict_valid"])
        b.state = "VALID"
        self.assertEqual(admission(b), "SYNCING")

    def test_hash_identity_does_not_hide_nonbest_difference(self):
        b, ob = self.point()
        b.bids.update(levels([dict(price="0.3", size="5")]))
        r = RequestWindow(ob, "1", b).report(b)
        self.assertEqual(r["at_response"], "depth_mismatch")
        self.assertTrue(r["conflict"])
        self.assertIsNone(r["historical_ws_seq"])

    def test_block_cross_gap_and_reconnect(self):
        for attr, new in [("connection", ("s", "c2")), ("candidate_interval_id", "b")]:
            b, ob = self.point()
            win = RequestWindow(ob, "1", b)
            setattr(b, attr, new)
            self.assertIsNone(win.report(b)["historical_ws_seq"])

    def test_window_boot_and_missing_legs(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        gate = Intervals(db)
        b = SimpleNamespace(
            bridged=True, checked_id=1, last=2, bids={1: 1}, asks={2: 1}
        )
        key = ("binance_spot", "c", "BTCUSDT")
        ids = []
        for i, boot in enumerate(["a", "a", "b", "b"]):
            ids.append(
                gate.step(
                    dict(
                        boot_id=boot, record_seq=i + 1, session_id="x", recv_mono_ns=i
                    ),
                    *key,
                    b,
                )
            )
        self.assertNotEqual(ids[1], ids[2])
        for legs in [[], iter([]), [key, key], [key]]:
            with self.assertRaises(ValueError):
                require_window(db, "x", "a", legs, 0, 3)

    def test_gap_then_stale_inflight_rest_must_not_bridge(self):
        for source, path in [
            ("binance_spot", "https://api.binance.com/api/v3"),
            ("binance_futures_public", "https://fapi.binance.com/fapi/v1"),
        ]:
            r = ExternalRebuilder(strict_bridge=True)
            book = r.books[source, "ETHUSDT"]
            conn = "ws"
            i = frame = 0

            def push(kind, obj, c="ws"):
                nonlocal i, frame
                i += 1
                if kind == "ws_message":
                    frame += 1
                h = dict(
                    session_id="s",
                    source=source,
                    stream_type=kind,
                    record_seq=i,
                    connection_id=c,
                    recv_utc_ns=i,
                    recv_mono_ns=i,
                    boot_id="boot",
                    frame_seq=frame,
                )
                r.apply(h, msg(obj))

            def request():
                push(
                    "rest_request",
                    dict(method="GET", url=path + "/depth?symbol=ETHUSDT&limit=1000"),
                    "rest",
                )

            def response(id):
                push(
                    "rest_response",
                    dict(lastUpdateId=id, bids=[["10", "1"]], asks=[["11", "1"]]),
                    "rest",
                )
                push(
                    "rest_response_metadata",
                    dict(status=200, body_complete=True, response_record_seq=i),
                    "rest",
                )

            def update(u, v, pu):
                push(
                    "ws_message",
                    dict(
                        e="depthUpdate", s="ETHUSDT", U=u, u=v, pu=pu, b=[], a=[], E=123
                    ),
                )

            push("connection_open", {})
            update(10, 12, 9)
            request()
            response(11)
            self.assertTrue(book.bridged)
            request()
            response(12)
            self.assertEqual(admission(book), "VALID")
            request()
            update(15, 16, 14)
            update(17, 19, 16)
            response(18)
            self.assertFalse(book.bridged)
            request()
            response(18)
            self.assertTrue(book.bridged)
            self.assertNotEqual(admission(book), "VALID")
            request()
            response(19)
            self.assertEqual(admission(book), "VALID")
            push("disconnect", {})
            self.assertNotEqual(admission(book), "VALID")

    def test_probes_dont_start_with_scout(self):
        rt = Runtime(None, None, {}, None)
        rt.members = {"m": {"outcomes": {"1": "Up", "2": "Down"}}}
        self.assertEqual(
            [
                rt.probe_order(["3", "1", "2"], {"3": 0, "1": 0, "2": 0}, i, 5)
                for i in range(4)
            ],
            ["1", "1", "1", "3"],
        )

    def test_monitor_refuses_release_even_if_healthy(self):
        (self.base / "derived").mkdir()
        (self.base / "l0.json").write_bytes(
            msg(dict(phase="running", session="s", utc_ns=20, selected=1))
        )
        (self.base / "derived/l1.json").write_bytes(
            msg(
                dict(
                    session="s",
                    utc_ns=20,
                    strict_events=dict(numerator=0, denominator=100),
                    pending_snapshots=2,
                )
            )
        )
        r = check(self.base, 21)
        self.assertIn("strict_events below minimum", r["alerts"])
        self.assertIn("snapshot pending", r["alerts"])
        self.assertFalse(r["strict_release"])

    def test_restart_and_disconnect_cannot_stitch(self):
        with Recorder(self.raw, codec="zstd1", batch_records=1, reserve_bytes=0) as rec:
            rec.receive(
                "m2_control",
                "membership",
                "s",
                msg(
                    dict(
                        action="join",
                        market=dict(outcomes={"1": "Yes", "2": "No"}, slug="s"),
                        cid="M",
                    )
                ),
            )
            for c in ("a", "b"):
                rec.receive("polymarket", "connection_open", c, b"{}")
                rec.receive(
                    "polymarket",
                    "subscription_attempt",
                    c,
                    msg(dict(assets_ids=["1", "2"])),
                )
                if c == "b":
                    ws(rec, msg(dict(delta([change("1")]), market="M")), c)
                ws(rec, msg(dict(book("1"), market="M")), c)
                rec.receive("polymarket", "disconnect", c, b"{}")
        q = process(self.raw, self.base / "derived")
        self.assertEqual(q["frame_errors"]["delta without current snapshot"], 1)
        restored = process(self.raw, self.base / "derived")
        self.assertEqual(q["strict_events"], restored["strict_events"])
        with closing(sqlite3.connect(self.base / "derived/l1.sqlite")) as db:
            self.assertEqual(
                db.execute("select count(*) from intervals").fetchone()[0], 0
            )
            with self.assertRaises(ValueError):
                require_window(
                    db, rec.session, rec.boot, [("polymarket", "b", "1")], 1, 10
                )

    def test_no_quiet_success_when_a_shard_cannot_connect(self):
        (self.base / "derived").mkdir()
        (self.base / "l0.json").write_bytes(
            msg(
                dict(
                    phase="running",
                    session="x",
                    utc_ns=1,
                    selected=40,
                    planned_tokens=80,
                )
            )
        )
        (self.base / "derived/l1.json").write_bytes(
            msg(dict(session="x", utc_ns=1, planned_tokens=80, missing_snapshots=16))
        )
        self.assertIn(
            "planned tokens without confirmed snapshots", check(self.base, 2)["alerts"]
        )

    def test_split_preserves_entire_linked_group(self):
        from m2.discovery import catalog, periods, Scout
        from m2.universe import feeds_from_plan

        now = 1797061560

        def m(i, slug):
            return dict(
                conditionId=str(i),
                clobTokenIds=[str(2 * i), str(2 * i + 1)],
                outcomes=["Up", "Down"],
                slug=slug,
                active=True,
                closed=False,
                enableOrderBook=True,
                endDate="2027-01-01T00:00:00Z",
            )

        a = [m(i, slug) for i, slug in enumerate(periods(now))]
        b = [dict(title="ETH thresholds", id="g", markets=[m(21, "b1"), m(22, "b2")])]
        cfg = json.loads(Path("config/sony-phase4.json").read_text())
        p = catalog(a, b, now * 10**9, cfg, Scout())["plan"]
        self.assertEqual(len(p["connections"]), 2)
        self.assertEqual(set(p["connections"][1]["conditions"]), {"21", "22"})
        self.assertEqual(len(feeds_from_plan(p)), 5)
        self.assertEqual(
            catalog(a, b, now * 10**9, dict(cfg, condition_cap=9), Scout())["plan"][
                "selected_conditions"
            ],
            8,
        )

    def test_core_roll_during_optional_paging_outage(self):
        from m2.discovery import catalog, periods, Scout, roll_core, transitions
        from m2.universe import feeds_from_plan

        now = 1797061500
        slugs = sorted(set(periods(now)) | set(periods(now + 300)))

        def row(slug, i):
            return dict(
                conditionId=str(i),
                clobTokenIds=[str(i * 2), str(i * 2 + 1)],
                outcomes=["Up", "Down"],
                slug=slug,
                active=True,
                closed=False,
                enableOrderBook=True,
                endDate="2027-01-01T00:00:00Z",
            )

        rows = [row(slug, i) for i, slug in enumerate(slugs)]
        cfg = json.loads(Path("config/sony-phase4.json").read_text())
        side = [dict(title="ETH levels", id="d", markets=[row("a", 50), row("b", 51)])]
        old = catalog(rows, side, now * 10**9, cfg, Scout())
        at = (now + 300) * 10**9
        new = catalog(rows, [], at, cfg, Scout())
        self.assertIsNone(roll_core(old, dict(new, missing_core=["btc"]), cfg, at))
        self.assertIsNone(roll_core(old, new, dict(cfg, max_connections=1), at))
        r = roll_core(old, new, cfg, at)
        self.assertEqual(r["phase"], "core_roll")
        self.assertEqual(r["plan"]["selected_conditions"], 10)
        self.assertEqual(feeds_from_plan(old["plan"])[1], feeds_from_plan(r["plan"])[1])
        self.assertEqual(r["plan"]["retained_observed_ns"], now * 10**9)
        self.assertIsNone(roll_core(r, new, cfg, at))
        changes = list(transitions(old["members"], r["members"], at))
        self.assertEqual(
            sorted(x["action"] for x in changes), ["exit", "exit", "join", "join"]
        )

    def test_boundary_refresh_is_bounded(self):
        runtime = Runtime(
            None, None, dict(discovery_seconds=20, separate_core=True), None
        )
        self.assertEqual(runtime.discovery_delay(590, 592), 9)
        self.assertEqual(runtime.discovery_delay(590, 601), 1)
        self.assertEqual(runtime.discovery_delay(602, 605), 20)
