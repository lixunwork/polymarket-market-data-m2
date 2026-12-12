"""Bounded two-process public integration check. Terminates only its own L1 child."""

import argparse, json, sqlite3, subprocess, sys, time
from pathlib import Path
from m2.audit import audit
from m2.storage import manifest_read
from m2.service import atomic


def main():
    a = argparse.ArgumentParser()
    a.add_argument("root", type=Path)
    a.add_argument("config")
    a.add_argument("--checkpoint", action="store_true")
    a.add_argument("--seconds", type=int, choices=range(24, 121), default=48)
    args = a.parse_args()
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
    worker = None
    try:
        until(lambda: (root / "l0.json").exists(), 8)
        worker = tail()
        status = root / "derived/l1.json"
        until(
            lambda: (
                status.exists()
                and json.loads(status.read_text())["seq"] > 20
                and (
                    not args.checkpoint or json.loads(status.read_text())["last"] >= 10
                )
            ),
            min(60, args.seconds - 8),
        )
        report.update(
            l0=l0.pid, l1=worker.pid, first_status=json.loads(status.read_text())
        )
        worker.kill()
        report["exit"] = worker.wait(timeout=5)
        report["before"] = count()
        time.sleep(4)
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
                "SELECT count(*) FROM frames"
            ).fetchone()[0]
            report["ws_during_l1_stop"] = db.execute(
                "SELECT count(*) FROM frames WHERE kind='ws_message' AND seq>? AND seq<=?",
                (report["before"], report["after"]),
            ).fetchone()[0]
        report["seconds"] = time.monotonic() - start
        atomic(root / "isolation.json", report)
        atomic(root / "audit.json", audit(root / "raw", full_verify=True))
        assert (
            report["after"] > report["before"]
            and report["ws_during_l1_stop"] > 0
            and report["exit"] == -9
            and report["l0_exit"] == report["clean_exit"] == 0
        )
        assert (
            report["unique_l1_rows"]
            == count()
            == report["l0_stats"]["stats"]["received"]
        )
        print(json.dumps(report, indent=2))
    finally:
        for child in (worker, l0):
            if child and child.poll() is None:
                child.terminate()
                child.wait(timeout=15)


if __name__ == "__main__":
    main()
