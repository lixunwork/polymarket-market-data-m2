import asyncio, json, subprocess, sys, time, unittest
from pathlib import Path
from decimal import Decimal
from m2.readiness import coverage, budget, decide, GiB
from m2.service import Runtime, atomic
from m2.monitor import check
from m2.recorder import Recorder
from m2.checkpoint import encode, decode
from m2.orderbook import Book, Rebuilder
import test_phase7 as fixture


class Phase8(unittest.TestCase):
    def setUp(self):
        self.f = fixture.Phase7()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    def test_disk_failure_then_restart(self):
        proof = json.loads(
            subprocess.check_output([sys.executable, "scripts/p8_guard.py"])
        )
        self.assertGreaterEqual(proof["reserve"], 30 * GiB)
        self.assertTrue(proof["rejected_after_stop"])

    def test_joint_and_pair(self):
        self.f.record(32, concurrent=True)
        g = self.f.focus()
        s = coverage([g])
        self.assertEqual(s["B_ns"], g["joint_B_ns"])
        self.assertGreater(s["B_ns"], 0)
        self.assertGreaterEqual(s["pair_B_ns"], 8 * s["B_ns"])
        self.assertEqual(len(s["epochs"][0]["token_B_ns"]), 16)
        self.assertEqual(self.f.build()["counts"]["records"], 32 * 8 + 21)

    def test_incomplete(self):
        self.f.record(15, partial=True)
        s = coverage([self.f.focus()])
        self.assertEqual(s["B_ns"], 0)
        self.assertEqual(s["pair_plan_ns"], 8 * s["planned_ns"])
        self.assertGreater(s["pair_B_ns"], 0)

    def test_closed_by_default(self):
        self.assertFalse(decide({}, {})["ENGINEERING_TRIAL_READY"])
        complete = {k: True for k in decide({}, {})["engineering_blockers"]}
        self.assertTrue(decide(complete, {})["ENGINEERING_TRIAL_READY"])
        self.assertFalse(decide(complete, {})["STRICT_RESEARCH_READY"])
        for k in complete:
            self.assertFalse(
                decide(dict(complete, **{k: False}), {})["ENGINEERING_TRIAL_READY"]
            )

    def test_monitor_lag_and_strict(self):
        d = self.f.root
        t = time.time_ns()
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                session="s",
                stats={"committed": 25000},
                selected=8,
                planned_tokens=16,
                phase="running",
            ),
        )
        self.f.out.mkdir()
        for n in (1, 25000):
            atomic(
                self.f.out / "l1.json",
                dict(
                    utc_ns=t,
                    session="s",
                    planned_tokens=16,
                    seq=n,
                    strict_events=dict(numerator=0, denominator=10),
                ),
            )
            r = check(d, t)
            self.assertFalse(r["strict_release"])
            self.assertIn("strict_events below minimum", r["data_alerts"])
            self.assertEqual(
                "L1 lag or session mismatch" in r["operational_alerts"], n == 1
            )
        self.assertFalse(check(d, t + 15_000_000_000)["engineering_live_ok"])

    def test_restart_legacy_and_precision(self):
        b = Book("x", "Up", {Decimal("0.100"): Decimal("123456789123456789.10")})
        for data in [encode(b), ["book", encode(vars(b))]]:
            self.assertEqual(str(decode(data)), str(b))

    def test_copy_on_write_failed_batch(self):
        p = Rebuilder({"0": "Up", "1": "Down"})

        def apply(i, e):
            return p.apply(
                dict(
                    session_id="a",
                    record_seq=i,
                    frame_seq=i,
                    source="polymarket",
                    stream_type="ws_message",
                    connection_id="x",
                ),
                json.dumps(e).encode(),
            )

        self.assertTrue(apply(1, [fixture.book("0"), fixture.book("1")]))
        prior = p.books["0"]
        event = fixture.price(0, 101)
        event["price_changes"][1]["best_ask"] = "0.9"
        self.assertFalse(apply(2, event))
        self.assertEqual(prior.bids[Decimal("0.4")], 10)
        self.assertEqual(p.books["0"].state, "POLLUTED")

    def test_wal_plus_margin(self):
        r = budget(
            dict(
                observed_allocated=dict(L0=4, L1=2),
                reserve=30 * GiB,
                free_at_report=30 * GiB,
                measured_seconds=1,
            ),
            128,
        )
        self.assertEqual(r["six_hours"]["shortfall"], 6 * 21600 + 128)

    def test_resolve_only_complete(self):
        async def run():
            f = self.f
            with Recorder(f.raw) as r:
                rt = Runtime(r, f.root, f.cfg, asyncio.Event())

                async def wait(spec, stop):
                    await stop.wait()

                rt.supervise = wait
                rt.alert("discovery incomplete")
                rt.alert("queue >=80%")
                for complete in (False, True):
                    await rt.install_plan(
                        dict(f.plan, fetch_complete_within_limit=complete),
                        time.time_ns(),
                    )
                    self.assertEqual(
                        "discovery incomplete" in rt.active_errors, not complete
                    )
                    self.assertIn("queue >=80%", rt.active_errors)
                await rt.retire(list(rt.feeds))

        asyncio.run(run())

    def test_second_segment_error_rolls_back_entire_batch(self):
        import sqlite3
        from unittest.mock import patch
        from contextlib import closing
        from m2 import timing
        from m2.processor import process

        self.f.record(80)
        original = timing.save
        calls = []

        def after_one(p, row):
            calls.append(row["segment_id"])
            original(p, row)
            if len(calls) == 2:
                raise ValueError("injected at second segment")

        with patch.object(timing, "save", after_one):
            with self.assertRaisesRegex(ValueError, "injected"):
                process(self.f.raw, self.f.out, compact=True)
        with closing(sqlite3.connect(self.f.out / "l1.sqlite")) as db:
            for table in ("done", "timings", "restart", "trust", "blocks"):
                self.assertEqual(
                    db.execute("select count(*) from " + table).fetchone()[0], 0
                )
        result = self.f.build()
        self.assertEqual(result["grades"]["polymarket.B"], 656)
        self.assertEqual(result["counts"], self.f.build()["counts"])

    def test_monitor_awaits_replay_even_on_clean_live_state(self):
        d = self.f.root
        t = time.time_ns()
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                session="s",
                stats={"committed": 150},
                selected=8,
                planned_tokens=16,
                phase="running",
            ),
        )
        self.f.out.mkdir()
        ok = dict(numerator=150, denominator=150)
        atomic(
            self.f.out / "l1.json",
            dict(
                utc_ns=t,
                session="s",
                planned_tokens=16,
                seq=150,
                strict_events=ok,
                quote_checks=ok,
                rest_checks=ok,
            ),
        )
        r = check(d, t)
        self.assertEqual(r["evaluation"], "awaiting_stopped_audit")
        self.assertFalse(r["ENGINEERING_TRIAL_READY"])
        self.assertFalse(r["STRICT_RESEARCH_READY"])
        self.assertFalse(r["strict_release"])

    def test_slow_drain_keeps_heartbeat_and_reports_stall(self):
        async def exercise():
            f = self.f
            stop = asyncio.Event()
            with Recorder(f.raw) as r:
                rt = Runtime(
                    r, f.root, dict(f.cfg, binance=False, polymarket=False), stop
                )
                started = asyncio.Event()

                async def pending():
                    started.set()
                    await stop.wait()
                    await asyncio.sleep(16.2)

                rt.clocks = pending
                runner = asyncio.create_task(rt.run())
                await started.wait()
                stop.set()
                await runner
                last = json.loads((f.root / "l0.json").read_bytes())
                info = check(f.root, time.time_ns())
                self.assertEqual(last["phase"], "stopping")
                self.assertGreater(last["utc_ns"] - last["stopping_since_ns"], 14e9)
                self.assertNotIn("l0 heartbeat stale or clock jump", info["alerts"])
                self.assertIn("shutdown stalled or clock jump", info["alerts"])
                self.assertIn("L0 stopping", info["alerts"])
                self.assertFalse(info["engineering_live_ok"])
                self.assertFalse(info["STRICT_RESEARCH_READY"])

        asyncio.run(exercise())
