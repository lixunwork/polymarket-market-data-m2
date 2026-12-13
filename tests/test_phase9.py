import asyncio
import contextlib
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from m2.monitor import check
from m2.processor import process
from m2.readiness import GiB, coverage, decide, evaluate_full_depth
from m2.recorder import Recorder
from m2.service import Runtime, atomic
from m2.storage import manifest_read
import phase8_review
import test_phase7 as fixture


class _FakeWS:
    """Minimal async WS stub to verify immediate WS stop while REST drains."""

    def __init__(self, stop_signal, received_frames):
        self.stop_signal = stop_signal
        self.received_frames = received_frames
        self.sent = []
        self.counter = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def send(self, msg):
        self.sent.append(msg)

    async def recv(self, decode=False):
        await asyncio.sleep(0.05)
        self.counter += 1
        payload = json.dumps({"event_type": "pong_stub", "n": self.counter}).encode()
        self.received_frames.append(
            dict(n=self.counter, after_stop=self.stop_signal.is_set())
        )
        return payload


class Phase9(unittest.TestCase):
    def setUp(self):
        self.f = fixture.Phase7()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    # 1. P0-1: 44 matched, 32 unaligned, 0 failed counterexample (direct + phase8_review.assess)
    def test_p0_1_full_depth_44_matched_32_unaligned_never_passes(self):
        rest_checks = dict(
            numerator=44,
            denominator=76,
            failed=0,
            unchecked=32,
            ratio=44 / 76,
        )
        res = evaluate_full_depth(rest_checks)
        self.assertTrue(res["ANY_ALIGNED_DEPTH_MATCH"])
        self.assertEqual(res["UNALIGNED_DEPTH_COUNT"], 32)
        self.assertEqual(res["denominator"], 76)
        self.assertAlmostEqual(res["FULL_DEPTH_COVERAGE_RATIO"], 44 / 76, places=12)
        self.assertFalse(res["FULL_DEPTH_PASSED"])
        self.assertEqual(res["status"], "THRESHOLD_UNDEFINED")
        self.assertEqual(res["threshold_status"], "THRESHOLD_UNDEFINED")

        # Even if an explicit approved threshold (e.g., 0.95 or 1.0) is supplied,
        # 44/76 (57.89%) must fail with BELOW_COVERAGE_THRESHOLD.
        res_strict = evaluate_full_depth(rest_checks, coverage_threshold=0.95)
        self.assertTrue(res_strict["ANY_ALIGNED_DEPTH_MATCH"])
        self.assertEqual(res_strict["UNALIGNED_DEPTH_COUNT"], 32)
        self.assertFalse(res_strict["FULL_DEPTH_PASSED"])
        self.assertEqual(res_strict["status"], "BELOW_COVERAGE_THRESHOLD")

        # Explicit mismatch always fails even with 100% alignment.
        res_bad = evaluate_full_depth(
            dict(numerator=44, denominator=45, failed=1, unchecked=0),
            coverage_threshold=0.5,
        )
        self.assertFalse(res_bad["FULL_DEPTH_PASSED"])
        self.assertEqual(res_bad["status"], "FULL_DEPTH_MISMATCH")

        # Full coverage only passes when an explicit approved threshold is met and failed == 0.
        res_ok = evaluate_full_depth(
            dict(numerator=76, denominator=76, failed=0, unchecked=0),
            coverage_threshold=0.95,
        )
        self.assertTrue(res_ok["FULL_DEPTH_PASSED"])
        self.assertEqual(res_ok["status"], "FULL_DEPTH_PASSED")

    def test_p0_1_phase8_review_assess_rejects_44_of_76_full_depth(self):
        # Invoke production scripts/phase8_review.py:assess on a realistic stopped export.
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            src = w / "src"
            dest = w / "dest"
            src.mkdir()
            dest.mkdir()
            raw = src / "raw"
            raw.mkdir()
            (raw / "segments").mkdir()
            # Minimal valid manifest + segment + online.sqlite for capacity() and latency()
            with Recorder(raw) as rec:
                rec.receive("polymarket", "ws_message", "c1", b"PONG")
            process(raw, w / "online_derived", compact=True)
            import shutil

            shutil.copy2(w / "online_derived" / "l1.sqlite", src / "online.sqlite")
            t0 = time.time_ns()
            atomic(
                src / "l0.json",
                dict(
                    utc_ns=t0 + 25_000_000_000,
                    stopping_since_ns=t0 + 22_000_000_000,
                    session="s1",
                    phase="stopped",
                    failure=None,
                    alerts=[],
                    blocked=[],
                    queued=0,
                    queued_bytes=0,
                    stats=dict(received=1, committed=1, admitted=1, rejected=0),
                ),
            )
            atomic(
                src / "online-l1.json",
                dict(
                    session="s1",
                    seq=1,
                    strict_events=dict(numerator=1, denominator=1, ratio=1.0),
                    quote_checks=dict(numerator=1, denominator=1, ratio=1.0),
                    rest_checks=dict(
                        numerator=44,
                        denominator=76,
                        failed=0,
                        unchecked=32,
                        ratio=44 / 76,
                    ),
                ),
            )
            atomic(
                src / "isolation.json",
                dict(
                    unique_l1_rows=1,
                    timed_ws_during_l1_stop=1,
                    before=0,
                    after=1,
                    exit=-9,
                    l0_exit=0,
                    clean_exit=0,
                    stop_start_mono=10_000_000_000,
                    stop_end_mono=12_000_000_000,
                    catchup_seconds=0.1,
                    l0_stats=dict(
                        stats=dict(received=1, committed=1, admitted=1, rejected=0),
                        duration_s=10.0,
                    ),
                ),
            )
            atomic(
                src / "export-audit.json",
                dict(
                    issues=[],
                    hash_checks=dict(matched=1, failed=0, unchecked=0),
                    manifest_committed=1,
                    sessions=[dict(upstream_complete_proven=True)],
                ),
            )
            atomic(
                src / "budget.json",
                dict(
                    observed_allocated=dict(L0=1024, L1=1024),
                    reserve=30 * GiB,
                    free_at_report=100 * GiB,
                    measured_seconds=10.0,
                ),
            )
            # Minimal segments.jsonl + monitor.log + online-frames.csv.gz + markets.csv
            seg_rows = [
                dict(
                    worker=0,
                    mono=1_000_000_000,
                    n=1,
                    total_ns=1_000_000,
                    queued=0,
                    queued_bytes=0,
                    queued_logical_bytes=0,
                    oldest_wait_ns=0,
                    seq=1,
                    wal_bytes=4096,
                    db_bytes=4096,
                ),
                dict(
                    worker=0,
                    mono=20_000_000_000,
                    n=1,
                    total_ns=1_000_000,
                    queued=0,
                    queued_bytes=0,
                    queued_logical_bytes=0,
                    oldest_wait_ns=0,
                    seq=1,
                    wal_bytes=4096,
                    db_bytes=4096,
                ),
            ]
            (src / "segments.jsonl").write_text(
                "\n".join(json.dumps(r) for r in seg_rows) + "\n"
            )
            logs = [
                dict(
                    utc_ns=t0 + 10_000_000_000,
                    session="s1",
                    l0_phase="running",
                    alerts=[],
                    operational_alerts=[],
                    engineering_live_ok=True,
                    ok=True,
                    l0_committed=1,
                    l1_seq=1,
                ),
                dict(
                    utc_ns=t0 + 20_000_000_000,
                    session="s1",
                    l0_phase="running",
                    alerts=[],
                    operational_alerts=[],
                    engineering_live_ok=True,
                    ok=True,
                    l0_committed=1,
                    l1_seq=1,
                ),
                dict(
                    utc_ns=t0 + 23_000_000_000,
                    session="s1",
                    l0_phase="stopping",
                    alerts=["L0 stopping"],
                    operational_alerts=["L0 stopping"],
                    engineering_live_ok=False,
                    ok=False,
                    l0_committed=1,
                    l1_seq=1,
                ),
                dict(
                    utc_ns=t0 + 26_000_000_000,
                    session="s1",
                    l0_phase="stopped",
                    alerts=["L0 stopped"],
                    operational_alerts=["L0 stopped"],
                    engineering_live_ok=False,
                    ok=False,
                    l0_committed=1,
                    l1_seq=1,
                ),
            ]
            (src / "monitor.log").write_text(
                "\n".join("INFO M2 HEALTH " + json.dumps(x) for x in logs) + "\n"
            )
            import gzip

            with gzip.open(src / "online-frames.csv.gz", "wt") as gz:
                gz.write(
                    "seq,record_seq,source,stream_type,recv_mono_ns,fsync_mono_ns,apply_mono_ns,timing_mode\n"
                    "1,1,polymarket,ws_message,1000000000,1001000000,1002000000,online\n"
                )
            (dest / "markets.csv").write_text(
                "cid,slug,pool,frames,ws_bytes,zstd1_bytes,zstd3_bytes\nc1,btc-updown-5m-1,A,1,100,50,45\n"
            )
            guard = w / "guard.json"
            atomic(
                guard,
                dict(
                    reserve=30 * GiB,
                    states=[["FAILED", "disk safety reserve"], ["CLOSED", None]],
                    rejected_after_stop=True,
                    verified=dict(matched=1, failed=0, unchecked=0),
                ),
            )
            tests_log = w / "tests.log"
            tests_log.write_text(
                "test_ws_transport_limit_and_real_reconnect (test_phase_next.Regression.test_ws_transport_limit_and_real_reconnect) ... ok\nOK\n"
            )
            # Build a minimal valid 16-token focus group
            tokens = {
                str(1000 + i): dict(
                    slug=f"m{i // 2}",
                    observed_B_ns=10_000_000_000,
                    subscriptions=[
                        dict(
                            conn="c1",
                            request_mono=0,
                            snapshot_mono=1_000_000,
                            stop=20_000_000_000,
                        )
                    ],
                )
                for i in range(16)
            }
            groups = [
                dict(
                    start_ns=0,
                    end_ns=10_000_000_000,
                    planned_ns=10_000_000_000,
                    joint_B_ns=10_000_000_000,
                    joint_A_ns=0,
                    max_gap_ns=0,
                    split_ns=0,
                    lost_token_ns={},
                    tokens=tokens,
                    timeline=[
                        dict(start=0, end=10_000_000_000, missing=[], loss={})
                    ],
                )
            ]
            summary = dict(records=1, unresolved=[], segments=1, grades=dict(C=0))
            with contextlib.redirect_stdout(io.StringIO()):
                res = phase8_review.assess(src, dest, summary, groups, guard, tests_log)
            self.assertFalse(res["gates"]["strict_checks"]["full_depth"])
            self.assertIn("full_depth", res["gates"]["research_blockers"])
            self.assertFalse(res["gates"]["STRICT_RESEARCH_READY"])
            self.assertTrue(res["full_depth"]["ANY_ALIGNED_DEPTH_MATCH"])
            self.assertEqual(res["full_depth"]["UNALIGNED_DEPTH_COUNT"], 32)
            self.assertAlmostEqual(
                res["full_depth"]["FULL_DEPTH_COVERAGE_RATIO"], 44 / 76, places=12
            )
            self.assertFalse(res["full_depth"]["FULL_DEPTH_PASSED"])
            self.assertEqual(res["full_depth"]["status"], "THRESHOLD_UNDEFINED")

    # 2 & 3 & 6. P0-2: WS stops immediately before slow REST drain, stopping heartbeat updates every ~1s, clean stop
    def test_p0_2_ws_stops_before_slow_rest_and_stopping_heartbeat_ticks(self):
        async def exercise():
            f = self.f
            stop = asyncio.Event()
            ws_frames = []
            ws_closed_at = []
            rest_done_at = []
            heartbeats = []

            feed_flag = asyncio.Event()

            def fake_connector(url, **kwargs):
                return _FakeWS(feed_flag, ws_frames)

            with Recorder(f.raw) as r:
                rt = Runtime(
                    r, f.root, dict(f.cfg, binance=False, polymarket=False), stop
                )
                started = asyncio.Event()

                async def slow_rest():
                    started.set()
                    await stop.wait()
                    await asyncio.sleep(3.2)
                    rest_done_at.append(time.monotonic())

                rt.clocks = slow_rest
                # Launch a real feed supervised with our fake WS
                from m2.feeds import capture_connection

                async def fake_feed():
                    res = await capture_connection(
                        r,
                        "polymarket",
                        "wss://example.invalid/ws",
                        {"assets_ids": ["1", "2"], "type": "market"},
                        connector=fake_connector,
                        stop_event=feed_flag,
                    )
                    ws_closed_at.append(time.monotonic())
                    return res

                rt.feeds[("1", "2")] = (feed_flag, asyncio.create_task(fake_feed()))

                runner = asyncio.create_task(rt.run())
                await started.wait()
                await asyncio.sleep(0.25)
                self.assertGreater(len(ws_frames), 0)
                stop.set()

                # Poll l0.json while slow REST is draining to verify 1s stopping heartbeats
                for _ in range(5):
                    await asyncio.sleep(0.6)
                    if (f.root / "l0.json").exists():
                        snap = json.loads((f.root / "l0.json").read_bytes())
                        if snap.get("phase") == "stopping":
                            heartbeats.append(snap["utc_ns"])
                            info = check(f.root, snap["utc_ns"])
                            self.assertIn("L0 stopping", info["alerts"])
                            self.assertNotIn(
                                "l0 heartbeat stale or clock jump", info["alerts"]
                            )
                            self.assertNotIn(
                                "shutdown stalled or clock jump", info["alerts"]
                            )
                await runner

            # Final stopped health write (as in service.run)
            final = rt.health("stopped")
            self.assertEqual(final["phase"], "stopped")
            self.assertIsNone(final["failure"])
            self.assertEqual(final["queued"], 0)
            self.assertEqual(final["queued_bytes"], 0)
            # WS closed well before slow REST finished draining
            self.assertTrue(ws_closed_at and rest_done_at)
            self.assertLess(ws_closed_at[0], rest_done_at[0] - 1.5)
            # Stopping heartbeat advanced multiple times during the 3.2s drain
            self.assertGreaterEqual(len(set(heartbeats)), 2)
            # At most 1 in-flight WS frame could complete after stop was signalled
            after_stop_frames = [x for x in ws_frames if x["after_stop"]]
            self.assertLessEqual(len(after_stop_frames), 1)
            # Manifest session is cleanly CLOSED and L1 cursor matches L0 committed
            with closing(manifest_read(f.raw)) as m:
                sess = m.execute("select state, reason from sessions").fetchone()
                self.assertEqual(tuple(sess), ("CLOSED", None))
                committed = m.execute(
                    "select coalesce(sum(count),0) from segments where status='COMMITTED'"
                ).fetchone()[0]
            # Run real L1 processor in follow mode until cursor catches up to committed
            def caught_up():
                p = f.out / "l1.json"
                if not p.exists():
                    return False
                return json.loads(p.read_bytes()).get("seq") == committed

            process(f.raw, f.out, follow=True, stop=caught_up, compact=True)
            l1 = json.loads((f.out / "l1.json").read_bytes())
            self.assertEqual(l1["seq"], committed)
            self.assertEqual(l1["seq"], final["stats"]["committed"])
            self.assertEqual(final["stats"]["rejected"], 0)
            with closing(sqlite3.connect(f.out / "l1.sqlite")) as db:
                total_rows = db.execute("select sum(records) from blocks").fetchone()[0]
                self.assertEqual(total_rows, committed)

        asyncio.run(exercise())

    # 4. P0-2: 15-second stopping timeout alert
    def test_p0_2_stopping_timeout_15s_triggers_stall_alert(self):
        d = self.f.root
        t0 = time.time_ns()
        self.f.out.mkdir(exist_ok=True)
        atomic(
            self.f.out / "l1.json",
            dict(utc_ns=t0 + 15_500_000_000, session="s1", planned_tokens=16, seq=10),
        )
        # At 14s: still stopping, NOT stalled
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t0 + 14_000_000_000,
                stopping_since_ns=t0,
                session="s1",
                phase="stopping",
                stats={"committed": 10},
                selected=8,
                planned_tokens=16,
            ),
        )
        ok_info = check(d, t0 + 14_000_000_000)
        self.assertIn("L0 stopping", ok_info["alerts"])
        self.assertNotIn("shutdown stalled or clock jump", ok_info["alerts"])

        # At 15.5s: heartbeat is fresh, but stopping_since_ns >= 15s -> stalled alert!
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t0 + 15_500_000_000,
                stopping_since_ns=t0,
                session="s1",
                phase="stopping",
                stats={"committed": 10},
                selected=8,
                planned_tokens=16,
            ),
        )
        stalled_info = check(d, t0 + 15_500_000_000)
        self.assertIn("L0 stopping", stalled_info["alerts"])
        self.assertIn("shutdown stalled or clock jump", stalled_info["alerts"])
        self.assertNotIn("l0 heartbeat stale or clock jump", stalled_info["alerts"])
        self.assertFalse(stalled_info["engineering_live_ok"])

    # 7. P0-2: Abnormal stop distinguished from normal stop
    def test_p0_2_abnormal_stop_distinguished_from_normal_stop(self):
        async def exercise():
            f = self.f
            stop = asyncio.Event()
            with Recorder(f.raw) as r:
                rt = Runtime(
                    r, f.root, dict(f.cfg, binance=False, polymarket=False), stop
                )

                async def boom():
                    await asyncio.sleep(0.05)
                    raise RuntimeError("injected abnormal failure")

                rt.clocks = boom
                with self.assertRaisesRegex(RuntimeError, "injected abnormal failure"):
                    await rt.run()
            final = rt.health("stopped")
            self.assertIsNotNone(final["failure"])
            self.assertIn("injected abnormal failure", final["failure"])
            info = check(f.root, final["utc_ns"])
            self.assertIn("L0 stopped", info["alerts"])
            self.assertFalse(info["engineering_live_ok"])
            with closing(manifest_read(f.raw)) as m:
                sess = m.execute("select state, reason from sessions").fetchone()
                self.assertEqual(sess["state"], "FAILED")
                self.assertIn("injected abnormal failure", sess["reason"])

        asyncio.run(exercise())

    # 8. P0-3: Single core epoch with zero joint B cannot be masked by another epoch
    def test_p0_3_single_zero_epoch_not_masked_by_second_epoch(self):
        self.f.record(15, partial=True)
        zero_group = self.f.focus()
        # Reset fixture for a healthy 16-token group
        f2 = fixture.Phase7()
        f2.setUp()
        self.addCleanup(f2.doCleanups)
        f2.record(32, concurrent=True)
        good_group = f2.focus()

        combined = coverage([zero_group, good_group])
        self.assertEqual(len(combined["epochs"]), 2)
        self.assertEqual(combined["epochs"][0]["B_ns"], 0)
        self.assertGreater(combined["epochs"][1]["B_ns"], 0)
        self.assertGreater(combined["B_ns"], 0)
        # Production core gate from scripts/phase8_review.py:
        # requires EVERY epoch to have B_ns > 0!
        core_ok = combined["B_ns"] > 0 and all(
            ep["B_ns"] > 0 for ep in combined["epochs"]
        )
        self.assertFalse(core_ok)

    # 9. P0-3: One-sided orderbook cannot enter B grade (stays C, 0 joint B)
    def test_p0_3_one_sided_book_rejected_from_B_grade(self):
        one_sided_book = [
            dict(
                event_type="book",
                asset_id=str(i),
                market=str(i // 2),
                timestamp="100",
                hash="a" * 40,
                bids=[{"price": "0.4", "size": "10"}] if i % 2 == 0 else [],
                asks=[] if i % 2 == 0 else [{"price": "0.6", "size": "10"}],
            )
            for i in range(16)
        ]
        # Also send a delta on the one-sided book to verify grade remains C
        one_sided_delta = dict(
            event_type="price_change",
            market="0",
            timestamp="101",
            price_changes=[
                dict(
                    asset_id="0",
                    side="BUY",
                    price="0.4",
                    size="12",
                    best_bid="0.4",
                    best_ask="",
                    hash="b" * 40,
                ),
                dict(
                    asset_id="1",
                    side="BUY",
                    price="0.4",
                    size="12",
                    best_bid="0.4",
                    best_ask="",
                    hash="b" * 40,
                ),
            ],
        )
        with Recorder(self.f.raw) as self.f.r:
            self.f.send("selection", self.f.plan, control=True)
            for cid, m in self.f.plan["members"].items():
                self.f.send(
                    "membership", dict(action="join", cid=cid, market=m), control=True
                )
            self.f.send("connection_open", {})
            self.f.send("subscription_attempt", dict(assets_ids=self.f.ids))
            self.f.send("ws_message", one_sided_book)
            self.f.send("ws_message", one_sided_delta)
            self.f.send("disconnect", {})
            for cid, m in self.f.plan["members"].items():
                self.f.send(
                    "membership",
                    dict(action="exit", cid=cid, market=m, reason="session ended"),
                    control=True,
                )
        report = self.f.build()
        self.assertEqual(report["grades"].get("polymarket.B", 0), 0)
        self.assertGreater(
            report["grades"].get("reject.one-sided or empty depth", 0), 0, report["grades"]
        )
        g = self.f.focus()
        self.assertEqual(g["joint_B_ns"], 0)

    # 10. P0-3: Market rotation boundary tracks entering tokens and per-epoch metrics separately
    def test_p0_3_market_rotation_boundary_separate_epochs(self):
        # Epoch 0: tokens 0..15; Epoch 1: tokens 16..31 (complete rotation)
        def make_group(offset, start_ns, end_ns, b_ns):
            tokens = {
                str(offset + i): dict(
                    slug=f"slug-{offset // 16}-{i // 2}",
                    observed_B_ns=b_ns,
                    subscriptions=[
                        dict(
                            conn="c1",
                            request_mono=start_ns,
                            snapshot_mono=start_ns + 500_000_000,
                            stop=end_ns,
                        )
                    ],
                )
                for i in range(16)
            }
            timeline = []
            if b_ns < end_ns - start_ns:
                timeline.append(
                    dict(
                        start=start_ns,
                        end=end_ns - b_ns,
                        missing=[str(offset)],
                        loss={str(offset): "snapshot_delay"},
                    )
                )
            if b_ns > 0:
                timeline.append(
                    dict(start=end_ns - b_ns, end=end_ns, missing=[], loss={})
                )
            return dict(
                start_ns=start_ns,
                end_ns=end_ns,
                planned_ns=end_ns - start_ns,
                joint_B_ns=b_ns,
                joint_A_ns=0,
                max_gap_ns=end_ns - start_ns - b_ns,
                split_ns=0,
                lost_token_ns=(
                    {"snapshot_delay": end_ns - start_ns - b_ns}
                    if b_ns < end_ns - start_ns
                    else {}
                ),
                tokens=tokens,
                timeline=timeline,
            )

        g0 = make_group(0, 0, 10_000_000_000, 8_000_000_000)
        g1 = make_group(16, 10_000_000_000, 20_000_000_000, 9_500_000_000)
        cov = coverage([g0, g1])
        self.assertEqual(len(cov["epochs"]), 2)
        self.assertEqual(cov["epochs"][0]["entering"], [])
        self.assertEqual(len(cov["epochs"][1]["entering"]), 16)
        self.assertEqual(cov["epochs"][0]["B_ns"], 8_000_000_000)
        self.assertEqual(cov["epochs"][1]["B_ns"], 9_500_000_000)
        self.assertEqual(cov["epochs"][1]["rotation_wait_ns"], 500_000_000)
        self.assertEqual(cov["epochs"][1]["rotation_only_ns"], 500_000_000)

    # 11. Disk safety protection during stopping phase & via p8_guard.py
    def test_disk_protection_guard_and_stopping_reserve(self):
        proof = json.loads(
            subprocess.check_output([sys.executable, "scripts/p8_guard.py"])
        )
        self.assertGreaterEqual(proof["reserve"], 30 * GiB)
        self.assertEqual(
            proof["states"], [["FAILED", "disk safety reserve"], ["CLOSED", None]]
        )
        self.assertTrue(proof["rejected_after_stop"])
        self.assertEqual(
            proof["verified"], dict(matched=1, failed=0, unchecked=0)
        )


if __name__ == "__main__":
    unittest.main()
