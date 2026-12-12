"""Synthetic inputs through production L0/L1, never counted as live subscriptions."""

import json
import sqlite3
import tempfile
import unittest
from io import BytesIO
from pathlib import Path
from decimal import Decimal
from m2.admission import mirror, require_window
from m2.discovery import catalog, periods, transitions, Scout
from m2.monitor import check
from m2.orderbook import Rebuilder
from m2.processor import process, asof
from m2.recorder import Recorder
from m2.rest import capture_rest_once
from m2.storage import replay
from test_core import book, ws, msg, change, delta


class Production(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raw = Path(self.tmp.name) / "raw"
        self.derived = self.raw.parent / "derived"

    def rest(self, rec, url, data):
        class Response(BytesIO):
            status = 200
            headers = {}

        return capture_rest_once(rec, url, opener=lambda *a, **kw: Response(msg(data)))

    def test_valid_intervals_two_venues_source_gap_and_guard(self):
        spot = "binance_spot"
        fut = "binance_futures_public"
        snap = dict(lastUpdateId=101, bids=[["100", "2"]], asks=[["101", "5"]])

        def update(r, src, seq, **kw):
            row = dict(
                e="depthUpdate",
                s="BTCUSDT",
                U=seq,
                u=seq,
                pu=seq - 1,
                b=[],
                a=[],
                E=seq,
            )
            ws(r, msg(dict(row, **kw)), src, src)

        with Recorder(self.raw, codec="zstd1", reserve_bytes=0, batch_records=2) as r:
            for src, path in [
                (spot, "https://api.binance.com/api/v3"),
                (fut, "https://fapi.binance.com/fapi/v1"),
            ]:
                r.receive(src, "connection_open", src, b"{}")
                url = path + "/depth?symbol=BTCUSDT&limit=1000"
                update(r, src, 100, u=102)
                self.rest(r, url, snap)
                self.rest(r, url, dict(snap, lastUpdateId=102))
                update(r, src, 103)
            update(r, spot, 104)
            update(r, fut, 104)
            update(r, spot, 106)
            update(r, fut, 105)
            update(r, spot, 107, u=109)
            self.rest(
                r,
                "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000",
                dict(snap, lastUpdateId=108),
            )
            self.rest(
                r,
                "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000",
                dict(snap, lastUpdateId=109),
            )
            update(r, spot, 110)
            update(r, fut, 106, pu=104)
        q = process(self.raw, self.derived)
        self.assertEqual(q["external"]["compared"], 3)
        self.assertEqual(q["external"]["counters"]["rejected"], 2)
        with sqlite3.connect(self.derived / "l1.sqlite") as db:
            rows = db.execute(
                "select source,start_mono,end_mono,id from intervals order by start_seq"
            ).fetchall()
            self.assertEqual([x[0] for x in rows], [spot, fut, spot])
            self.assertNotEqual(rows[0][-1], rows[-1][-1])
            legs = [(x, x, "BTCUSDT") for x in (spot, fut)]
            shared = require_window(db, r.session, r.boot, legs, rows[1][1], rows[0][2])
            self.assertEqual(len(shared), 2)
            for bad in (legs, legs[:1]):
                with self.assertRaises(ValueError):
                    require_window(db, r.session, r.boot, bad, rows[0][1], rows[2][2])
            self.assertGreater(rows[1][2], rows[0][2])
            with self.assertRaises(ValueError):
                require_window(
                    db,
                    r.session,
                    r.boot,
                    legs + [("polymarket", "p", "t")],
                    rows[1][1],
                    rows[0][2],
                )

    def test_mirror_fixed_outcome_and_connection_isolation(self):
        a = dict(book("1"), market="A")
        b = dict(
            book("2"),
            market="A",
            bids=[{"price": "0.4", "size": "9"}, {"price": "0.3", "size": "7"}],
            asks=[{"price": "0.6", "size": "12"}, {"price": "0.7", "size": "2"}],
        )
        with Recorder(self.raw, reserve_bytes=0) as r:
            ws(r, msg([a, b]), "c1")
            ws(r, msg(dict(book("3"), market="B")), "c2")
            r.receive("binance_spot", "disconnect", "c3", b"{}")
            ws(r, msg(delta([change("1", size="20")])), "c1")
            ws(r, msg(dict(a, market="changed")), "c1")
            r.receive("polymarket", "disconnect", "c1", b"{}")
        rb = Rebuilder({"1": "Yes", "2": "No", "3": "Yes"})
        records = list(replay(self.raw, mode="exploratory"))
        for h, p in records[:3]:
            rb.apply(h, p)
        bids, _ = mirror(rb.books["1"], rb.books["2"])
        self.assertEqual(bids[Decimal(".4")], 12)
        rb.apply(*records[3])
        with self.assertRaises(ValueError):
            mirror(rb.books["1"], rb.books["2"])
        self.assertFalse(rb.apply(*records[4]))
        rb.apply(*records[5])
        self.assertEqual(rb.books["3"].state, "SYNCING")
        self.assertEqual(rb.books["1"].state, "DISCONNECTED")

    def test_relaunch_and_history_causality(self):
        with Recorder(self.raw, reserve_bytes=0, codec="zstd3", batch_records=1) as r:
            for fee in (17, 25):
                self.rest(
                    r,
                    "https://clob.polymarket.com/fee-rate?token_id=123",
                    dict(base_fee=fee),
                )
        q = process(self.raw, self.derived)
        resumed = process(self.raw, self.derived)
        self.assertEqual(q["counts"], resumed["counts"])
        with sqlite3.connect(self.derived / "l1.sqlite") as db:
            self.assertEqual(db.execute("select count(*) from frames").fetchone()[0], 6)
            self.assertIsNone(asof(db, r.session, "123", "/fee-rate", 2))
            self.assertEqual(
                asof(db, r.session, "123", "/fee-rate", 5)[1]["base_fee"], 17
            )
            db.execute("UPDATE restart SET digest='wrong'")
        with self.assertRaises(ValueError):
            process(self.raw, self.derived)

    def test_selection_roll_and_liquidity(self):
        seconds = 1797060000
        ns = seconds * 10**9

        def market(i, slug):
            return dict(
                conditionId=str(i),
                clobTokenIds=[str(i * 2), str(i * 2 + 1)],
                slug=slug,
                active=True,
                closed=False,
                enableOrderBook=True,
                endDate="2027-01-01T00:00:00Z",
                outcomes=["Up", "Down"],
                liquidityNum=4000,
                volume24hr=5000,
                spread=0.01,
            )

        core = [market(i, s) for i, s in enumerate(periods(seconds))]
        cfg = json.loads(Path("config/production.json").read_text())
        scout = Scout()
        for i in range(3):
            scout.add(
                "44",
                dict(
                    asset_id="44",
                    bids=[
                        dict(price=str(Decimal(".50") + Decimal(".01") * i), size="500")
                    ],
                    asks=[
                        dict(price=str(Decimal(".51") + Decimal(".01") * i), size="500")
                    ],
                    hash=str(i),
                ),
                ns - (2 - i) * 2 * 10**9,
                100,
            )
        events = [
            dict(
                id="b",
                title="Bitcoin thresholds",
                markets=[market(20, "b1"), market(21, "b2")],
            ),
            dict(id="c", title="Weather", markets=[market(22, "rain")]),
            dict(
                id="d",
                title="Election",
                tags=[{"label": "Politics"}],
                markets=[market(23, "vote")],
            ),
        ]
        result = catalog(core, events, ns, cfg, scout)
        self.assertEqual(
            set(m["pool"] for m in result["members"].values()), set("ABCD")
        )
        self.assertEqual(len(result["members"]), 12)
        self.assertFalse(result["missing_core"])
        new = catalog(core, events, ns, dict(cfg, condition_cap=9), scout)
        self.assertFalse({"20", "21"} & new["members"].keys())
        self.assertTrue(
            all(
                x["action"] == "exit"
                for x in transitions(result["members"], new["members"], ns)
            )
        )

    def test_monitor_dead_or_corrupt(self):
        self.assertFalse(check(self.raw.parent, 10)["ok"])
        (self.raw.parent / "l0.json").write_text("incomplete")
        self.assertIn(
            "l0 heartbeat missing or corrupt", check(self.raw.parent, 10)["alerts"]
        )
