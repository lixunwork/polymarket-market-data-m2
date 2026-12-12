"""Offline delivery verification. No network or server writes."""

import argparse, collections, csv, gzip, json, shutil, sqlite3, subprocess, sys, tempfile
from pathlib import Path
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from m2.timing import rows, COLUMNS
from m2.storage import manifest_read, read_records
from verify_phase5 import previous, runs, downtime, BASE, ORIGINAL
from verify_delivery import verify_files, load, stable, require
from phase6_review import build

P5 = "4d812f2f37916890a2402c1d7050178bde1c9b8261bb87be75dabadd56556856"
HISTORICAL = ("first", "second", "third", "fourth", "fifth", "sixth", "seventh")


def cases(root):
    fix = root / "audit"
    changes = load(fix / "changed-levels.json")
    windows = load(fix / "production-windows.json")
    targets = {(d["run"], d["seq"], d["token"]): d for d in changes}
    seen = 0
    for name, items in windows.items():
        actual = {
            (x["seq"], x["token"]): x
            for x in load(root / "reports" / name / "conflicts.json")
        }
        require(len(actual) == len(items) == 6, "case count")
        for old in items:
            x = actual[old["seq"], old["token"]]
            require(
                all(
                    x[k] == old[k]
                    for k in ("prior", "ts", "hash", "market", "conn", "elapsed_ns")
                ),
                "anchor mismatch",
            )
            require(
                not x["explore"] and not x["strict"] and x["best_same"], "window gate"
            )
            diff = targets.pop((name, x["seq"], x["token"]))
            require(
                x["change"] == [list(map(str, c)) for c in diff["changes"]],
                "level evidence",
            )
            seen += len(x["change"])
    require(not targets and seen == 146, "missing level differences")
    print("12/12 conflict windows denied, 146/146 differences matched", flush=True)


def online(src, raw, dest, work):
    iso = load(src / "isolation.json")
    downtime(raw, src / "isolation.json")
    online = src / "online.sqlite"
    require(runs(online) == runs(dest / "l1.sqlite"), "online vs replay intervals")
    require(
        stable(load(src / "online-quality.json"))
        == stable(load(dest / "quality.json")),
        "online vs replay grades",
    )
    modes = collections.Counter()

    def l0():
        with closing(manifest_read(raw)) as m:
            for r in m.execute("select * from segments order by rowid"):
                for h, _ in read_records(raw / "segments" / r["filename"]):
                    yield h, r

    def ledger(path):
        with closing(
            sqlite3.connect(path.resolve().as_uri() + "?immutable=1", uri=True)
        ) as db:
            yield from rows(db)

    previous_mono = 0
    with gzip.open(src / "online-frames.csv.gz", "rt", newline="") as stream:
        csvrows = csv.reader(stream)
        require(next(csvrows) == list(COLUMNS), "timing header")
        for r, line, (h, seg) in zip(ledger(online), csvrows, l0(), strict=True):
            s, seq, segment, boot, processor, started, mode, wall, mono, ns, ok = r
            require(line == ["" if a is None else str(a) for a in r], "csv row")
            require(
                (s, seq, segment, boot)
                == (h["session_id"], h["record_seq"], seg["segment_id"], h["boot_id"]),
                "frame identity",
            )
            require(
                processor == boot
                and wall > 0
                and ns >= 0
                and mono >= previous_mono
                and h["recv_mono_ns"]
                <= h["dequeued_mono_ns"]
                <= seg["data_fsync_mono_ns"]
                <= mono - ns,
                "time order",
            )
            require(
                mode == ("live" if h["recv_mono_ns"] >= started else "catchup"), "mode"
            )
            if iso["stop_start_mono"] <= h["recv_mono_ns"] <= iso["stop_end_mono"]:
                require(
                    mode == "catchup" and mono >= iso["stop_end_mono"],
                    "unobserved time",
                )
            previous_mono = mono
            modes[mode] += 1
    require(
        dict(modes) == iso["timing_modes"] and modes["live"] and modes["catchup"],
        "mode count",
    )
    restart = work / "resumed"
    restart.mkdir()
    shutil.copyfile(online, restart / "l1.sqlite")
    process(raw, restart)
    require(
        all(
            a == b
            for a, b in zip(ledger(online), ledger(restart / "l1.sqlite"), strict=True)
        ),
        "changed first times",
    )
    print(
        "Online identity, monotonic order, CSV, restart and isolation verified",
        dict(modes),
        flush=True,
    )


def process(raw, dest):
    subprocess.run(
        [sys.executable, "-m", "m2.processor", str(raw), str(dest), "--compact"],
        stdout=subprocess.DEVNULL,
        check=True,
    )


def verify(name, src, base, root):
    work = base / name
    raw = work / "raw"
    shutil.copytree(src / "raw", raw)
    dest = work / "derived"
    process(raw, dest)
    actual = work / "reports"
    r = build(raw, dest, actual)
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
    if name == "eighth":
        online(src, raw, dest, work)
    return r["records"], r["segments"], r["grades"], r["positive_windows"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("package", type=Path)
    root = parser.parse_args().package.resolve()
    verify_files(root)
    cases(root)
    with tempfile.TemporaryDirectory() as td:
        base = Path(td)
        previous(root / "baseline.zip", P5, base / "five")
        previous(base / "five/baseline.zip", BASE, base / "four")
        previous(base / "four/baseline.zip", ORIGINAL, base / "three")
        with ThreadPoolExecutor(2) as pool:
            tasks = {}
            for name in (
                "second",
                "seventh",
                "eighth",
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
                        else base / "five" if name == "seventh" else root
                    )
                )
                tasks[name] = pool.submit(
                    verify, name, src / "evidence" / name, base, root
                )
            for key, job in tasks.items():
                print(key, job.result(), flush=True)
    print("Replay verified. No release approval.")


if __name__ == "__main__":
    main()
