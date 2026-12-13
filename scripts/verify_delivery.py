"""Verify all bytes, then reproduce recorded diagnostic counts on disposable copies."""
import argparse
import csv
from concurrent.futures import ProcessPoolExecutor
import gzip
import hashlib
import json
import shutil
import tempfile
from pathlib import Path
from m2.audit import audit
from m2.processor import process
from m2.storage import replay


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def load(path):
    return json.loads(path.read_bytes())


def stable(q):
    return {k:v for k,v in q.items() if k not in ("resources","latency_ns")}


def verify_group(src, temp):
    raw = temp / "raw"
    shutil.copytree(src / "raw", raw)
    report = audit(raw, full_verify=True)
    require(report == load(src / "audit.json"), f"audit mismatch {src}")
    q = process(raw, temp / "derived")
    require(stable(q) == stable(load(src / "quality.json")), f"quality mismatch {src}")
    require(q["counts"]["records"] == load(src / "l0.json")["stats"]["received"],
            f"record count mismatch {src}")
    for key in ("strict_events", "subscriptions", "full_depth", "best", "best_compared_only",
                "joint_focus_ns", "condition_time_ns"):
        m = q[key]
        require(m["numerator"] + m["failed"] + m["unchecked"] == m["denominator"], key)
    second = process(raw, temp / "derived")
    require(stable(q) == stable(second), "checkpoint restart")
    timing = src / "online-frames.csv.gz"
    if timing.exists():
        isolation = src / "isolation.json"
        pause = load(isolation) if isolation.exists() else {}
        during = 0
        with gzip.open(timing, "rt", newline="") as f:
            n = 0
            for n, row in enumerate(csv.DictReader(f), 1):
                require(int(row["seq"]) == n and row["session"] == report["sessions"][0]["session_id"],
                        "online ledger out of order")
                require(int(row["recv_mono"]) <= int(row["dequeued"]) <= int(row["fsync_mono"])
                        <= int(row["applied_mono"]), "invalid timing")
                if (pause and pause["before"] < n <= pause["after"] and row["kind"] == "ws_message"
                        and int(row["recv_mono"]) >= pause.get("stop_start_mono", 0)
                        and int(row["fsync_mono"]) <= pause.get("stop_end_mono", 2**63 - 1)):
                    during += 1
            require(n == load(src / "online-l1.json")["seq"], "online length")
        if pause:
            require(during == pause["ws_during_l1_stop"], "downtime evidence mismatch")
            require(n == q["counts"]["records"], "L1 did not finish")
            require(stable(load(src / "online-quality.json")) == stable(q), "online counts mismatch")
    return dict(records=q["counts"]["records"], segments=report["manifest_committed"],
                ws=q["counters"]["raw_ws_messages"], strict=q["strict_events"]["numerator"])


def verify_files(root):
    expected = set()
    for line in (root / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        path = root / name
        require(path.resolve().is_relative_to(root.resolve()) and not path.is_symlink(), name)
        require(hashlib.sha256(path.read_bytes()).hexdigest() == digest, name)
        expected.add(path)
    actual = {p for p in root.rglob("*") if p.is_file()} - {root / "SHA256SUMS"}
    require(actual == expected, "unexpected or missing files")
    print("verified files", len(expected), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    root = parser.parse_args().root
    verify_files(root)
    with tempfile.TemporaryDirectory() as d:
        base = Path(d)
        src = root / "previous/evidence"
        short = base / "short"
        shutil.copytree(src / "short", short)
        require(audit(short, full_verify=True) == load(src / "short-audit.json"), "short audit")
        print("short", sum(1 for _ in replay(short, mode="exploratory")), flush=True)
        groups = [src / name for name in ("live", "isolation", "resumed")]
        groups += [root / "evidence" / name for name in ("first", "second", "third")]
        with ProcessPoolExecutor(max_workers=2) as pool:
            results = [(g.name, pool.submit(verify_group, g, base / g.name)) for g in groups]
            for name, task in results:
                print(name, task.result(), flush=True)


if __name__ == "__main__":
    main()
