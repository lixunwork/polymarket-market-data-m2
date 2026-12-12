"""New Phase 5 tests. Synthetic fixtures pass through real Recorder and CLI."""

import json, sqlite3, sys, subprocess, tempfile, unittest, time
from contextlib import closing
from pathlib import Path
from m2.recorder import Recorder
from m2.processor import asof
from m2.trust import window
from m2.storage import manifest_read


def enc(v):
    return json.dumps(v).encode()


def snap(t="1", ts=100):
    return dict(
        event_type="book",
        market="m",
        asset_id=t,
        timestamp=str(ts),
        hash="e" * 40,
        bids=[dict(price="0.30", size="8"), dict(price="0.2", size="9")],
        asks=[dict(price="0.70", size="8")],
    )


def change(ts=101, qty="9"):
    return dict(
        event_type="price_change",
        market="m",
        timestamp=str(ts),
        price_changes=[
            dict(
                asset_id="1",
                side="BUY",
                price="0.30",
                size=qty,
                best_bid="0.30",
                best_ask="0.70",
                hash="f" * 40,
            )
        ],
    )


class Phase5(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.raw = self.root / "raw"
        self.dest = self.root / "compiled"
        self.poly = "polymarket"
        self.n = 0

    def collect(self):
        self.rec = Recorder(self.raw, reserve_bytes=0, codec="zstd1", batch_records=2)
        return self.rec

    def send(self, k, v, c="a", s="polymarket"):
        return self.rec.receive(s, k, c, enc(v), is_ws=k == "ws_message")

    def prepare(self):
        self.send(
            "membership",
            dict(
                cid="m",
                market=dict(outcomes={"1": "Up", "2": "Down"}, slug="test"),
                action="join",
            ),
            "admin",
            "m2_control",
        )
        self.send("connection_open", {})
        self.send("subscription_attempt", dict(assets_ids=["1", "2"]))

    def rest(self, url, body, s="polymarket"):
        self.n += 1
        c = "r" + str(self.n)
        self.send("rest_request", dict(url=url, method="GET"), c, s)
        seq = self.send("rest_response", body, c, s)
        self.send(
            "rest_response_metadata",
            dict(status=200, response_record_seq=seq, body_complete=True),
            c,
            s,
        )

    def build(self, compact=True):
        dst = self.dest if compact else self.root / "full"
        r = subprocess.run(
            [sys.executable, "-m", "m2.processor", str(self.raw), str(dst)]
            + (["--compact"] if compact else []),
            check=True,
            stdout=subprocess.PIPE,
        )
        return json.loads(r.stdout)

    def rows(self):
        with closing(sqlite3.connect(self.dest / "l1.sqlite")) as db:
            return db.execute(
                "select first,last,grade,closed from trust where token='1' order by first"
            ).fetchall()

    def test_recovery_no_crossing_after_poison_and_reconnect(self):
        with self.collect() as r:
            self.prepare()
            for e in (
                snap(),
                change(),
                change(99),
                change(102),
                snap(ts=103),
                change(104),
            ):
                self.send("ws_message", e)
            self.send("disconnect", {})
            self.send("connection_open", {}, "b")
            self.send("subscription_attempt", dict(assets_ids=["1", "2"]), "b")
            self.send("ws_message", change(105), "b")
            self.send("ws_message", snap(ts=106), "b")
        q = self.build()
        self.assertEqual(q["strict_events"]["numerator"], 0)
        self.assertEqual([q["grades"]["polymarket." + k] for k in "BC"], [5, 3])
        with closing(sqlite3.connect(self.dest / "l1.sqlite")) as db:
            pairs = db.execute(
                "select begin_ns,end_ns from trust where grade='B' and conn='a' order by first"
            ).fetchall()
            self.assertEqual(len(pairs), 2)
            query = lambda a, b, explore: window(
                db, r.session, r.boot, [("polymarket", "a", "1")], a, b, explore=explore
            )
            self.assertEqual(query(*pairs[0], True)[0][-1], "B")
            with self.assertRaises(ValueError):
                query(*pairs[0], False)
            with self.assertRaises(ValueError):
                query(pairs[0][0], pairs[-1][-1], True)
        self.assertEqual(self.build()["grades"], q["grades"])

    def test_full_depth_conflict_hidden_below_best(self):
        with self.collect():
            self.prepare()
            self.send("ws_message", snap())
            ref = snap()
            ref["bids"][1]["size"] = "777"
            self.rest("https://clob.polymarket.com/book?token_id=1", ref)
            self.send("ws_message", change())
        q = self.build()
        self.assertEqual(q["full_depth"]["failed"], 1)
        self.assertEqual(self.rows()[0][-1], "independent full-depth mismatch")
        self.assertEqual(self.rows()[-1][2], "C")

    def test_partial_subscription_preserves_other_leg(self):
        with self.collect():
            self.prepare()
            self.send("ws_message", snap())
            self.send(
                "subscription_attempt", dict(operation="subscribe", assets_ids=["3"])
            )
            self.send(
                "unsubscribe_attempt", dict(operation="unsubscribe", assets_ids=["2"])
            )
            self.send("ws_message", change())
        q = self.build()
        self.assertEqual(q["subscriptions"]["denominator"], 3)
        self.assertEqual(self.rows(), [(4, 7, "B", None)])

    def test_missing_hash_empty_side_and_bad_quote_need_reanchor(self):
        with self.collect():
            self.prepare()
            for event in (
                dict(snap(), hash=None),
                change(),
                dict(snap(ts=102), asks=[]),
                snap(ts=103),
                change(104, "0"),
                change(105),
            ):
                self.send("ws_message", event)
        q = self.build()
        self.assertEqual(q["grades"]["polymarket.B"], 1)
        self.assertEqual(q["grades"]["polymarket.C"], 5)

    def test_compact_lookup_rebuild_and_daily(self):
        with self.collect() as r:
            self.prepare()
            self.rest(
                "https://gamma-api.polymarket.com/events/keyset?limit=1",
                dict(
                    events=[
                        dict(id="X", markets=[dict(conditionId="m", title="sample")])
                    ]
                ),
            )
            self.send("ws_message", snap())
        q = self.build()
        self.assertEqual(q["grades"], self.build(False)["grades"])
        with (
            closing(sqlite3.connect(self.dest / "l1.sqlite")) as db,
            closing(sqlite3.connect(self.root / "full/l1.sqlite")) as full,
        ):
            self.assertEqual(db.execute("select count(*) from frames").fetchone()[0], 0)
            key = (r.session, "m", "market", 7)
            self.assertEqual(asof(db, *key, raw=self.raw), asof(full, *key))
            self.assertIsNone(asof(db, r.session, "m", "market", 4, raw=self.raw))
            self.assertEqual(
                sum(
                    x["records"]
                    for x in json.loads((self.dest / "daily.json").read_text())[
                        "utc"
                    ].values()
                ),
                7,
            )

    def test_distinct_venues_cursor_break_and_independent_check(self):
        with self.collect():
            self.prepare()
            self.send("ws_message", snap())
            for venue, url in [
                ("binance_spot", "https://api.binance.com/api/v3/"),
                ("binance_futures_public", "https://fapi.binance.com/fapi/v1/"),
            ]:
                self.send("connection_open", {}, venue, venue)
                for sym in ("BTCUSDT", "ETHUSDT"):

                    def delta(u, v, prev):
                        self.send(
                            "ws_message",
                            dict(
                                s=sym,
                                e="depthUpdate",
                                E=1000 + v,
                                U=u,
                                u=v,
                                pu=prev,
                                b=[],
                                a=[],
                            ),
                            venue,
                            venue,
                        )

                    def depth(n):
                        self.rest(
                            url + "depth?symbol=" + sym + "&limit=100",
                            dict(lastUpdateId=n, bids=[["5", "4"]], asks=[["6", "3"]]),
                            venue,
                        )

                    delta(10, 12, 9)
                    depth(11)
                    depth(12)
                    delta(13, 14, 12)
                    delta(15, 16, 14)
                    delta(21, 22, 20)
                    delta(23, 25, 22)
                    depth(24)
                    delta(26, 27, 25)
            self.send("ws_message", change())
        q = self.build()
        self.assertEqual(q["external"]["compared"], 4)
        with closing(sqlite3.connect(self.dest / "l1.sqlite")) as db:
            self.assertEqual(
                db.execute(
                    "select count(*) from trust where grade='A' and events=2 and source like 'binance%'"
                ).fetchone()[0],
                4,
            )
            self.assertEqual(
                db.execute(
                    "select count(*) from trust where grade='A' and source='polymarket'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(len(self.rows()), 1)

    def test_l0_crash_restart_unknown_tail_and_safe_stop(self):
        cfg = json.loads(Path("config/sony-phase5.json").read_text())
        conf = self.root / "test.json"
        conf.write_bytes(
            enc(dict(cfg, polymarket=False, binance=False, batch_seconds=0.1))
        )
        command = [
            sys.executable,
            "-m",
            "m2.service",
            str(self.root / "session"),
            "--config",
            str(conf),
            "--service",
        ]
        self.raw = self.root / "session/raw"
        for i in range(2):
            proc = subprocess.Popen(command, stdout=subprocess.DEVNULL)
            try:
                limit = time.monotonic() + 10
                while True:
                    if time.monotonic() > limit:
                        self.fail("no committed record")
                    time.sleep(0.15)
                    if (self.raw / "manifest.sqlite").exists():
                        with closing(manifest_read(self.raw)) as db:
                            if (
                                db.execute(
                                    "select count(distinct session_id) from segments where status='COMMITTED'"
                                ).fetchone()[0]
                                == i + 1
                            ):
                                break
                (proc.kill if not i else proc.terminate)()
                self.assertEqual(proc.wait(10), -9 if not i else 0)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        with closing(manifest_read(self.raw)) as db:
            self.assertEqual(
                [x[0] for x in db.execute("select state from sessions order by rowid")],
                ["INTERRUPTED", "CLOSED"],
            )
        self.assertGreaterEqual(self.build()["counts"]["records"], 2)
