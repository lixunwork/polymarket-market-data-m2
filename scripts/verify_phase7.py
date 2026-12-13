"""Offline package verification. No external services are contacted."""

from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import argparse, sqlite3, tempfile, shutil
from contextlib import closing
from m2.focus import report, load
from m2.trust import window
from verify_phase5 import previous, BASE, ORIGINAL
from verify_phase6 import HISTORICAL, P5, process, online
from verify_delivery import verify_files, require
from phase6_review import build
from p7_measure import online as latency

P6 = "a3c46972e47f97aabf670445a712959637f36479f41dfc1b46cec8175d68f9e5"


def check_windows(db, groups):
    count = total = 0
    for g in groups:
        idx = {
            r["interval_id"]: r for z in g["tokens"].values() for r in z["intervals"]
        }
        require(len(g["tokens"]) == 16 and not g["joint_A_ns"], "core denominator")
        cursor = g["start_ns"]
        duration = 0
        for w in g["timeline"]:
            require(cursor == w["start"] < w["end"], "time discontinuity")
            cursor = w["end"]
            if w["missing"]:
                continue
            legs = [idx[k] for k in w["intervals"].values()]
            require(len(legs) == 16, "legs")
            args = (
                db,
                legs[0]["session"],
                legs[0]["boot"],
                [(x["source"], x["conn"], x["token"]) for x in legs],
                w["start"],
                w["end"],
            )
            require(len(window(*args, explore=True)) == 16, "positive interval")
            try:
                window(*args)
            except ValueError:
                pass
            else:
                raise ValueError("strict window")
            count += 1
            duration += w["end"] - w["start"]
        require(
            cursor == g["end_ns"] and duration == g["joint_B_ns"], "timeline accounting"
        )
        total += duration
    return count, total


def verify(name, src, tmp, root, old):
    work = tmp / name
    raw = work / "raw"
    shutil.copytree(src / "raw", raw)
    dest = work / "derived"
    process(raw, dest)
    actual = work / "reports"
    r = build(raw, dest, actual)
    if name != "ninth":
        for f in (old / "reports" / name).iterdir():
            require(
                f.read_bytes() == (actual / f.name).read_bytes(),
                "P6 difference " + name + f.name,
            )
    groups = report(actual)
    with closing(sqlite3.connect(dest / "l1.sqlite")) as db:
        windows = check_windows(db, groups)
    expected = root / "reports" / name
    require(
        {p.name for p in expected.iterdir()} == {p.name for p in actual.iterdir()},
        "file set",
    )
    for f in actual.iterdir():
        require(f.read_bytes() == (expected / f.name).read_bytes(), name + "/" + f.name)
    require(
        r["records"] == load(src / "l0.json")["stats"]["received"]
        and not r["unresolved"],
        "raw coverage",
    )
    if name == "ninth":
        online(src, raw, dest, work)
        info = latency(src)
        require(info == load(root / "evidence/live.json")["online"], "latency replay")
    return r["records"], r["segments"], r["grades"], windows


def main():
    a = argparse.ArgumentParser()
    a.add_argument("package", type=Path)
    root = a.parse_args().package.resolve()
    verify_files(root)
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        previous(root / "baseline.zip", P6, base / "six")
        previous(base / "six/baseline.zip", P5, base / "five")
        previous(base / "five/baseline.zip", BASE, base / "four")
        previous(base / "four/baseline.zip", ORIGINAL, base / "three")
        with ThreadPoolExecutor(3) as pool:
            jobs = {}
            for name in (
                "ninth",
                "second",
                "eighth",
                "seventh",
                "third",
                "sixth",
                "fifth",
                "fourth",
                "first",
            ):
                src = (
                    base / "three"
                    if name in HISTORICAL[:3]
                    else (
                        base / "four"
                        if name in HISTORICAL[3:6]
                        else (
                            base / "five"
                            if name == "seventh"
                            else base / "six" if name == "eighth" else root
                        )
                    )
                )
                jobs[name] = pool.submit(
                    verify, name, src / "evidence" / name, base, root, base / "six"
                )
            for name, job in jobs.items():
                print(name, job.result(), flush=True)
    print("Offline replay verified. No approval.")


if __name__ == "__main__":
    main()
