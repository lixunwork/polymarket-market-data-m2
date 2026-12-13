"""Synthetic L0 fixtures. All state transitions run via the production CLI."""

import json, sqlite3, unittest
from contextlib import closing
from test_phase5 import snap, change
from m2.trust import daily, window
from m2.timing import rows
import test_phase5 as base


def complement():
    b = snap("2")
    b["bids"].pop()
    b["asks"].append(dict(price="0.80", size="9"))
    return b


class Phase6(unittest.TestCase):
    def setUp(self):
        t = base.Phase5()
        t.setUp()
        self.addCleanup(t.doCleanups)
        self.t = t

    def feed(self, *events):
        t = self.t
        with t.collect():
            t.prepare()
            for e in events:
                t.send("ws_message", e)
        return t.build()

    def db(self):
        return closing(sqlite3.connect(self.t.dest / "l1.sqlite"))

    def test_same_marker_prior_revoked_across_segments(self):
        bad = snap(ts=101)
        bad["hash"] = "f" * 40
        bad["bids"][0]["size"] = "9"
        bad["bids"][1]["size"] = "7.01"
        q = self.feed(snap(), change(), bad, change(102), snap(ts=103), change(104))
        self.assertEqual([q["grades"]["polymarket." + g] for g in "BC"], [2, 4])
        with self.db() as db:
            self.assertEqual(
                json.loads(db.execute("select detail from conflicts").fetchone()[0])[
                    "change"
                ],
                [["0", "0.2", "9", "7.01"]],
            )
            self.assertEqual(sum(d["polymarket.B"] for d in daily(db).values()), 2)
            leg = [("polymarket", "a", "1")]

            def query(a, b):
                return window(
                    db, self.t.rec.session, self.t.rec.boot, leg, a, b, explore=True
                )

            old, last = db.execute(
                "select min(begin_ns),max(end_ns) from trust"
            ).fetchone()
            first, end = db.execute(
                "select begin_ns,end_ns from trust where grade='B'"
            ).fetchone()
            self.assertEqual(query(first, end)[0][:2], (8, 9))
            with self.assertRaises(ValueError):
                query(old, last)
            with self.assertRaises(ValueError):
                query(old, old + 1)
        self.assertEqual(self.t.build()["grades"], q["grades"])

    def test_retransmitted_disputed_snapshot_cannot_seed_recovery(self):
        bad = snap()
        bad["bids"][1]["size"] = "3.4"
        q = self.feed(snap(), bad, bad, change(), snap(ts=102), change(103))
        self.assertEqual(q["grades"]["polymarket.B"], 2)
        self.assertEqual(q["grades"]["polymarket.C"], 4)
        self.assertEqual(
            q["frame_errors"]["snapshot must advance beyond disputed timestamp"], 1
        )
        self.assertEqual(self.t.rows()[-1][:3], (8, 9, "B"))

    def test_joint_revocation_counted_once(self):
        e = change(qty="8")
        e["price_changes"].append(dict(e["price_changes"][0], asset_id="2"))
        bad = snap(ts=101)
        bad["hash"] = "f" * 40
        bad["asks"].append(dict(price="0.9", size="1"))
        q = self.feed([snap(), complement()], e, bad)
        self.assertEqual(q["grades"]["polymarket.B"], 0)
        self.assertEqual(q["grades"]["polymarket.C"], 4)
        self.assertEqual(
            q["grades"]["reject.retroactive same-marker full-depth mismatch"], 3
        )

    def duplicate(self, split, missing):
        e = change()
        good = dict(e["price_changes"][0])
        if missing:
            del e["price_changes"][0]["hash"]
        else:
            e["price_changes"][0]["best_bid"] = "0.01"
        if split:
            e = [e, change()]
        else:
            e["price_changes"].append(good)
        q = self.feed(snap(), e, change(102), snap(ts=103), change(104))
        self.assertEqual(q["grades"]["polymarket.B"], 3)
        self.assertEqual(q["grades"]["polymarket.C"], 2 + int(split))
        self.assertEqual(q["best"]["denominator"], 4)
        self.assertEqual(q["frame_errors"]["ambiguous repeated token in batch"], 1)
        self.assertEqual(q["best_compared_only"]["numerator"], 1)

    def test_repeated_bad_quote_then_good(self):
        self.duplicate(False, False)

    def test_repeated_missing_hash_then_good(self):
        self.duplicate(False, True)

    def test_repeated_across_frame_events(self):
        self.duplicate(True, False)

    def test_good_pair_and_identical_decimal_reanchor(self):
        e = change(qty="8")
        e["price_changes"].append(dict(e["price_changes"][0], asset_id="2"))
        ok = snap(ts=101)
        ok["hash"] = "f" * 40
        ok["bids"][1]["size"] = "9.000"
        q = self.feed([snap(), complement()], e, ok)
        self.assertEqual(q["grades"]["polymarket.B"], 4)
        self.assertEqual(q["counters"]["ws_same_marker_match"], 1)
        self.assertEqual(q["strict_events"]["numerator"], 0)

    def test_new_connection_has_independent_anchor(self):
        t = self.t
        with t.collect():
            t.prepare()
            t.send("ws_message", snap())
            t.send("disconnect", {})
            t.send("connection_open", {}, "b")
            t.send("subscription_attempt", dict(assets_ids=["1", "2"]), "b")
            other = snap()
            other["bids"][1]["size"] = "555"
            t.send("ws_message", other, "b")
        q = t.build()
        self.assertEqual(q["grades"]["polymarket.B"], 2)
        self.assertEqual(len(t.rows()), 2)

    def test_timing_committed_once_full_parity_and_checksum(self):
        self.feed(snap(), change())
        with self.db() as db:
            a = list(rows(db))
            self.assertEqual([x[1] for x in a], list(range(1, 6)))
            self.assertEqual({x[6] for x in a}, {"offline"})
        self.t.build()
        with self.db() as db:
            self.assertEqual(list(rows(db)), a)
            db.execute("update timings set digest='broken'")
            with self.assertRaises(ValueError):
                list(rows(db))
        self.t.build(False)
        with closing(sqlite3.connect(self.t.root / "full/l1.sqlite")) as db:
            self.assertEqual(
                [(x[1], *x[7:]) for x in rows(db)],
                db.execute(
                    "select seq,applied_ns,applied_mono,processing_ns,accepted from frames order by seq"
                ).fetchall(),
            )
