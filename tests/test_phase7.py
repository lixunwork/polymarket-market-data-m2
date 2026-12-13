"""Synthetic isolated diagnostics through Recorder, Runtime, L1 CLI and report entry points."""

import asyncio, json, sqlite3, subprocess, sys, tempfile, time, unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from m2.discovery import catalog, periods, Scout
from m2.service import Runtime
from m2.universe import feeds_from_plan
from m2.recorder import Recorder
from m2.storage import replay
from m2.timing import rows
from m2.trust import window
from m2.focus import report
from m2.processor import process, asof
from m2.feeds import capture_connection


def market(i, slug):
    return dict(
        conditionId=str(i),
        clobTokenIds=[str(i * 2), str(i * 2 + 1)],
        slug=slug,
        active=True,
        closed=False,
        enableOrderBook=True,
        endDate="2035-01-01T00:00:00Z",
        outcomes=["Up", "Down"],
        liquidityNum=4000,
        volume24hr=5000,
        spread=0.01,
    )


def book(t):
    return dict(
        event_type="book",
        market=str(int(t) // 2),
        asset_id=t,
        timestamp="100",
        hash="a" * 40,
        bids=[dict(price="0.4", size="10")],
        asks=[dict(price="0.6", size="10")],
    )


def price(i, ts, bad=False):
    return dict(
        event_type="price_change",
        market=str(i),
        timestamp=str(ts),
        price_changes=[
            dict(
                asset_id=str(2 * i + j),
                side="BUY" if not j else "SELL",
                price="0.4" if not j else "0.6",
                size=str(ts + int(bad and j)),
                best_bid="0.4",
                best_ask="0.6",
                hash="b" * 40,
            )
            for j in range(2)
        ],
    )


class Phase7(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.raw = self.root / "raw"
        self.out = self.root / "derived"
        self.cfg = json.loads(Path("config/sony-phase7.json").read_text())
        self.sec = int(time.time())
        self.core = [market(i, s) for i, s in enumerate(periods(self.sec))]
        self.plan = catalog(self.core, [], self.sec * 10**9, self.cfg, Scout())
        self.ids = [str(i) for i in range(16)]
        self.cli = [
            sys.executable,
            "-m",
            "m2.processor",
            str(self.raw),
            str(self.out),
            "--compact",
        ]

    def send(self, kind, data, conn="x", control=False):
        self.r.receive(
            "m2_control" if control else "polymarket",
            kind,
            conn,
            json.dumps(data).encode(),
            is_ws=kind == "ws_message",
        )

    def prepare(self, partial=False):
        self.send("selection", self.plan, control=True)
        for cid, m in self.plan["members"].items():
            self.send(
                "membership", dict(action="join", cid=cid, market=m), control=True
            )
        self.send("connection_open", {})
        self.send("subscription_attempt", dict(assets_ids=self.ids))
        self.send("ws_message", [book(t) for t in self.ids[: 15 if partial else 16]])

    def record(self, n=3, partial=False, concurrent=False):
        with Recorder(
            self.raw, codec="zstd1", batch_records=64, queue_records=16384
        ) as self.r:
            self.prepare(partial)

            def stream(i):
                for ts in range(101, 101 + n):
                    self.send("ws_message", price(i, ts))

            if concurrent:
                with ThreadPoolExecutor(4) as pool:
                    list(pool.map(stream, range(8)))
            else:
                for ts in range(101, 101 + n):
                    for i in range(8):
                        self.send("ws_message", price(i, ts))
            self.send("disconnect", {})
            for c, m in self.plan["members"].items():
                self.send(
                    "membership",
                    dict(cid=c, market=m, action="exit", reason="session ended"),
                    control=True,
                )

    def build(self):
        return json.loads(subprocess.check_output(self.cli))

    def focus(self):
        self.build()
        out = self.root / "report"
        subprocess.run(
            [
                sys.executable,
                "scripts/phase6_review.py",
                str(self.raw),
                str(self.out),
                str(out),
            ],
            check=True,
            stdout=subprocess.PIPE,
        )
        return report(out)[0]

    def test_16_and_auxiliary_rotation(self):
        other = catalog(
            self.core,
            [dict(id="group", title="Bitcoin", markets=[market(30, "other")])],
            self.sec * 10**9,
            self.cfg,
            Scout(),
        )
        for p in (self.plan, other):
            self.assertIn(
                set(self.ids),
                [
                    set(s[2]["assets_ids"])
                    for s in feeds_from_plan(p["plan"])
                    if s[0] == "polymarket"
                ],
            )
        self.assertGreater(len(other["members"]), 8)

    def test_exact_16_joint_window(self):
        self.record()
        g = self.focus()
        self.assertGreater(g["joint_B_ns"], 0)
        with closing(sqlite3.connect(self.out / "l1.sqlite")) as db:
            legs = [("polymarket", "x", t) for t in self.ids]
            for w in g["timeline"]:
                if w["missing"] == 0:
                    self.assertEqual(
                        len(
                            window(
                                db,
                                self.r.session,
                                self.r.boot,
                                legs,
                                w["start"],
                                w["end"],
                                explore=True,
                            )
                        ),
                        16,
                    )
                    with self.assertRaises(ValueError):
                        window(
                            db, self.r.session, self.r.boot, legs, w["start"], w["end"]
                        )

    def test_partial_snapshots_never_complete(self):
        self.record(partial=True)
        g = self.focus()
        self.assertEqual(g["joint_B_ns"], 0)
        self.assertEqual(g["max_gap_ns"], g["planned_ns"])
        self.assertIn("unconfirmed", g["lost_token_ns"])

    def test_disconnected_gaps_and_l0_metadata(self):
        self.record()
        g = self.focus()
        with closing(sqlite3.connect(self.out / "l1.sqlite")) as db:
            self.assertEqual(
                asof(db, self.r.session, "plan", "selection", 1, raw=self.raw)[1],
                self.plan,
            )
            with self.assertRaises(ValueError):
                window(
                    db,
                    self.r.session,
                    self.r.boot,
                    [("polymarket", "x", "0")],
                    g["start_ns"],
                    g["end_ns"],
                    explore=True,
                )

    def test_mirror_fallback_on_unequal_quantity(self):
        with Recorder(self.raw) as self.r:
            self.prepare()
            for i in range(101, 248):
                self.send("ws_message", price(0, i))
            self.send("ws_message", price(0, 248, True))
        q = self.build()
        self.assertEqual(q["counts"]["mirror_mismatch"], 1)
        self.assertEqual(q["grades"]["polymarket.C"], 1)

    def test_concurrent_market_input_ordered_processing(self):
        self.record(200, concurrent=True)
        q = self.build()
        self.assertEqual(q["grades"]["polymarket.B"], 1616)
        self.assertNotIn("stale delta", q["frame_errors"])

    def test_backlog_crash_resume_wal(self):
        self.record(1500)
        self.out.mkdir()
        (self.out / ".profile").touch()
        p = subprocess.Popen(self.cli + ["--follow"], stdout=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 20
            while not (self.out / "segments.jsonl").exists():
                if time.monotonic() > deadline or p.poll() != None:
                    raise AssertionError("no segment")
                time.sleep(0.01)
            p.kill()
            p.wait(timeout=5)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
        q = self.build()
        self.assertEqual(q["grades"]["polymarket.B"], 12016)
        samples = [
            json.loads(x)
            for x in (self.out / "segments.jsonl").read_text().splitlines()
        ]
        self.assertGreater(samples[0]["queued"], 10000)
        self.assertGreater(max(x["wal_bytes"] for x in samples), 0)
        self.assertEqual(samples[-1]["queued"], 0)
        with closing(sqlite3.connect(self.out / "l1.sqlite")) as db:
            self.assertEqual(len(list(rows(db))), q["counts"]["records"])
        self.assertEqual(q["grades"], self.build()["grades"])

    def test_30gib_plus_margin(self):
        self.record()
        with patch("m2.processor.shutil.disk_usage") as space:
            space.return_value.free = 30 * 1024**3 - 1
            with self.assertRaises(OSError):
                process(self.raw, self.out, compact=True)
        self.assertGreater(self.build()["counts"]["records"], 0)

    def test_targeted_repair_does_not_close_healthy_legs(self):
        async def run():
            stop = asyncio.Event()

            class Socket:
                async def __aenter__(s):
                    return s

                async def __aexit__(s, *a):
                    pass

                async def send(s, b):
                    pass

                async def recv(s, **kwargs):
                    stop.set()
                    return b"PONG"

            with Recorder(self.raw) as r:
                await capture_connection(
                    r,
                    "polymarket",
                    "wss://example.invalid",
                    dict(assets_ids=self.ids),
                    connector=lambda *a, **k: Socket(),
                    stop_event=stop,
                    refresh=lambda c: {"2", "3"},
                )

        asyncio.run(run())
        events = [
            json.loads(p)["assets_ids"]
            for h, p in replay(self.raw, mode="exploratory")
            if h["stream_type"] in ("subscription_attempt", "unsubscribe_attempt")
        ]
        self.assertEqual(events, [self.ids, ["2", "3"], ["2", "3"], sorted(self.ids)])

    def test_overlap_before_retiring_original_ids(self):
        async def run():
            # Only the remote catalog and socket are fixtures. A real L1
            # follower confirms the incoming target on the retained connection.
            edge = (self.sec // 300 + 1) * 300
            mapping = {m["slug"]: m for m in self.core}
            future = [
                mapping.get(s, market(i + 40, s)) for i, s in enumerate(periods(edge))
            ]
            nextplan = catalog(future, [], edge * 10**9, self.cfg, Scout())
            target = sorted(
                t for m in nextplan["members"].values() for t in m["outcomes"]
            )
            with Recorder(self.raw, batch_seconds=0.05) as self.r:
                rt = Runtime(self.r, self.root, self.cfg, asyncio.Event())

                async def catalog_response(url):
                    return {"markets": future}, time.time_ns()

                rt.get = catalog_response

                async def socket(spec, stop):
                    await stop.wait()

                rt.supervise = socket
                await rt.install_plan(self.plan, time.time_ns())
                key = tuple(sorted(self.ids))
                original = rt.feeds[key]
                self.send("connection_open", {})
                self.send("subscription_attempt", dict(assets_ids=self.ids))
                self.send("ws_message", [book(t) for t in self.ids])
                await rt.prewarm(edge)
                additions = sorted(set(target) - set(self.ids))
                self.assertEqual(
                    set(rt.specs[key][2]["assets_ids"]), set(target) | set(self.ids)
                )
                self.send(
                    "subscription_attempt",
                    dict(assets_ids=additions, operation="subscribe"),
                )
                self.send("ws_message", [book(t) for t in additions])
                p = subprocess.Popen(self.cli + ["--follow"], stdout=subprocess.DEVNULL)
                try:
                    await rt.install_plan(nextplan, edge * 10**9)
                    self.assertIs(original, rt.feeds[tuple(target)])
                    await rt.retire(list(rt.feeds))
                finally:
                    p.terminate()
                    p.wait(timeout=8)
            changes = [
                json.loads(b)
                for h, b in replay(self.raw, mode="exploratory")
                if h["stream_type"] == "rotation_decision"
            ]
            self.assertEqual(changes[0]["confirmation"]["connection"], "x")

        asyncio.run(run())

    def test_zstd_segments_long_series(self):
        from m2.codec import pack, unpack
        from m2.storage import manifest_read

        self.record(800)
        q = self.build()
        with closing(manifest_read(self.raw)) as m:
            segments = m.execute("select * from segments").fetchall()
        self.assertGreaterEqual(len(segments), 100)
        for r in segments:
            data = unpack((self.raw / "segments" / r["filename"]).read_bytes())
            for lv in ["zstd1", "zstd3"]:
                self.assertEqual(unpack(pack(data, lv)), data)
        self.assertEqual(sum(s["count"] for s in segments), q["counts"]["records"])
