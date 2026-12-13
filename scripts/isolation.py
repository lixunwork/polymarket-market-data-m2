"""Bounded two-process public integration check. Terminates only its own L1 child."""

import argparse, json, sqlite3, subprocess, sys, time
from pathlib import Path
from m2.audit import audit
from m2.storage import manifest_read, read_records
from m2.service import atomic


def main():
    a = argparse.ArgumentParser()
    a.add_argument("root", type=Path)
    a.add_argument("config")
    a.add_argument("--compact", action="store_true")
    a.add_argument("--busy", action="store_true")
    a.add_argument("--checkpoint", action="store_true")
    a.add_argument("--seconds", type=int, choices=range(24, 241), default=48)
    a.add_argument("--pause", type=int, choices=range(4, 21), default=15)
    a.add_argument("--steady", type=int, choices=range(0, 61), default=0)
    args = a.parse_args()
    if args.seconds < args.pause + 16:
        a.error("need time for both warm-up and observation")
    root = args.root
    if root.exists():
        raise FileExistsError(root)
    start = time.monotonic()

    def until(pred, seconds):
        limit = time.monotonic() + seconds
        while not pred():
            if time.monotonic() > limit:
                raise TimeoutError("integration predicate")
            time.sleep(0.1)

    def count():
        with manifest_read(root / "raw") as db:
            return db.execute(
                "SELECT COALESCE(SUM(count),0) FROM segments WHERE status='COMMITTED'"
            ).fetchone()[0]

    def tail():
        return subprocess.Popen(
            [
                sys.executable,
                "-m",
                "m2.processor",
                str(root / "raw"),
                str(root / "derived"),
                "--follow",
                *(["--compact"] if args.compact else []),
            ],
            stdout=subprocess.DEVNULL,
        )

    report = {}
    l0 = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "m2.service",
            str(root),
            "--config",
            args.config,
            "--seconds",
            str(args.seconds),
        ],
        stdout=subprocess.PIPE,
    )
    monitor = None
    worker = None
    try:
        until(lambda: (root / "l0.json").exists(), 8)
        monitor = subprocess.Popen([sys.executable, "-m", "m2.monitor", str(root)])
        worker = tail()
        status = root / "derived/l1.json"
        previous = 0

        def ready():
            nonlocal previous
            if time.monotonic() - start < args.steady or not status.exists():
                return False
            state = json.loads(status.read_text())
            if state["seq"] <= 20 or (args.checkpoint and state["last"] < 10):
                return False
            events = state["strict_events"]["denominator"]
            fresh = events - previous
            previous = events
            return not args.busy or fresh >= 50

        try:
            until(ready, min(85, args.seconds - args.pause - 12))
        except TimeoutError:
            # No injection without evidence of a busy stream. Allow L0 to finish,
            # preserve the failed check, and leave all records available for audit.
            report["failure"] = "warm-up not established"
            atomic(root / "warmup.json", report)
            l0.communicate(timeout=args.seconds + 25)
            if status.exists():
                until(lambda: json.loads(status.read_text())["seq"] == count(), 40)
            raise
        report.update(
            l0=l0.pid, l1=worker.pid, first_status=json.loads(status.read_text())
        )
        worker.kill()
        report["exit"] = worker.wait(timeout=5)
        report["before"] = count()
        report["stop_start_mono"] = time.monotonic_ns()
        time.sleep(args.pause)
        report["stop_end_mono"] = time.monotonic_ns()
        report["after"] = count()
        worker = tail()
        report["restarted_l1"] = worker.pid
        restart = time.monotonic()
        until(lambda: json.loads(status.read_text())["seq"] >= report["after"], 45)
        report["catchup_seconds"] = time.monotonic() - restart
        body, _ = l0.communicate(timeout=args.seconds + 20)
        report["l0_exit"] = l0.returncode
        report["l0_stats"] = json.loads(body)
        until(lambda: json.loads(status.read_text())["seq"] == count(), 40)
        report["last_status"] = json.loads(status.read_text())
        worker.terminate()
        report["clean_exit"] = worker.wait(timeout=12)
        with sqlite3.connect(root / "derived/l1.sqlite") as db:
            report["unique_l1_rows"] = db.execute(
                "SELECT sum(records) FROM blocks"
                if args.compact
                else "SELECT count(*) FROM frames"
            ).fetchone()[0]
            from m2.timing import rows
            from collections import Counter

            report["timing_modes"] = dict(Counter(r[6] for r in rows(db)))
            if sum(report["timing_modes"].values()) != count():
                raise RuntimeError("timing count mismatch")
            report["ws_during_l1_stop"] = report["timed_ws_during_l1_stop"] = 0
            with manifest_read(root / "raw") as manifest:
                for row in manifest.execute(
                    "select * from segments where status='COMMITTED'"
                ):
                    if (
                        row["data_fsync_mono_ns"] > report["stop_end_mono"]
                        or row["last_seq"] <= report["before"]
                    ):
                        continue
                    for h, p in read_records(
                        root / "raw" / "segments" / row["filename"]
                    ):
                        if (
                            h["stream_type"] == "ws_message"
                            and report["before"] < h["record_seq"] <= report["after"]
                            and h["recv_mono_ns"] >= report["stop_start_mono"]
                        ):
                            report["ws_during_l1_stop"] += 1
                            if p not in (b"PING", b"PONG"):
                                data = json.loads(p)
                                report["timed_ws_during_l1_stop"] += int(
                                    any(
                                        "timestamp" in e
                                        for e in (
                                            data if isinstance(data, list) else [data]
                                        )
                                    )
                                )
        report["seconds"] = time.monotonic() - start
        atomic(root / "isolation.json", report)
        atomic(root / "audit.json", audit(root / "raw", full_verify=True))
        if not (
            report["after"] > report["before"]
            and report["ws_during_l1_stop"] > 0
            and report["timed_ws_during_l1_stop"] > 0
            and report["exit"] == -9
            and report["l0_exit"] == report["clean_exit"] == 0
        ):
            raise RuntimeError("no proven WS persistence during pause or unclean exit")
        if not (
            report["unique_l1_rows"]
            == count()
            == report["l0_stats"]["stats"]["received"]
        ):
            raise RuntimeError("online frame count mismatch")
        print(json.dumps(report, indent=2))
    finally:
        for child in (monitor, l0, worker):
            if child and child.poll() is None:
                child.terminate()
                child.wait(timeout=15)


if __name__ == "__main__":
    main()
