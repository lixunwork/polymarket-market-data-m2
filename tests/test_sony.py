from types import SimpleNamespace
from unittest import TestCase
from m2.time_sync import observe_clock


class SonyClock(TestCase):
    def sample(self, offset, leap="normal"):
        def run(command, **kwargs):
            if command[0] == "chronyc":
                raise FileNotFoundError
            data = "yes" if command[1] == "show" else f"Leap: {leap}\nOffset: {offset}\n"
            return SimpleNamespace(returncode=0, stdout=data)
        return observe_clock(runner=run)

    def test_last_poll_is_never_used_as_current_correction(self):
        for text, ns in [("+55.890ms", 55890000), ("-23us", -23000)]:
            clock = self.sample(text)
            self.assertEqual(clock["last_poll"]["reported_offset_ns"], ns)
            self.assertIsNone(clock["ntp_offset_ns"])

    def test_no_untrusted_poll(self):
        self.assertNotIn("last_poll", self.sample("unknown"))
        self.assertNotIn("last_poll", self.sample("1s", "unsynchronized"))


class SonyDelivery(TestCase):
    def test_export_reads_live_wal_of_stopped_session(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from scripts.export_stopped import export
        from m2.recorder import Recorder
        from m2.service import atomic
        import sqlite3
        import contextlib
        import json
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            run = base / "run"
            raw = run / "raw"
            with Recorder(raw, reserve_bytes=0, codec="zstd1") as rec:
                rec.receive("example", "ws_message", "test", b"test", is_ws=True)
            atomic(run / "l0.json", dict(phase="stopped", failure=None, stats=rec.stats))
            with contextlib.closing(sqlite3.connect(raw / "manifest.sqlite")) as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.execute("UPDATE sessions SET reason='wal-only'")
                db.commit()
                self.assertGreater((raw / "manifest.sqlite-wal").stat().st_size, 0)
                dest = base / "copy"
                export(base, dest)
                self.assertFalse((dest / "raw/manifest.sqlite-wal").exists())
                result = json.loads((dest / "export-audit.json").read_text())
                self.assertEqual(result["sessions"][0]["reason"], "wal-only")
                self.assertEqual(result["hash_checks"]["matched"], 1)
                with self.assertRaises(FileExistsError):
                    export(base, dest)
