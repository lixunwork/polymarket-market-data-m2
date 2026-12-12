"""Offline delivery check. Rebuild grades from all L0 ledgers without making network requests."""

import argparse, hashlib, json, shutil, sqlite3, subprocess, sys, tempfile, zipfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from m2.storage import manifest_read, read_records
from phase5_review import build
from verify_delivery import verify_files, require, load, stable

BASE = "175a0b03f935b538a803f3fb36d0735d98851c2ee3dec091ea92292f22595929"
ORIGINAL = "9112ce18e85699c92375bf272ca1b3d479d7fc44f2ab0ddebdf2b73e11ae3f20"


def previous(path, sha, dest):
    require(hashlib.sha256(path.read_bytes()).hexdigest() == sha, "old package hash")
    with zipfile.ZipFile(path) as z:
        z.extractall(dest)
    verify_files(dest)


def runs(path):
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?immutable=1", uri=True)
    ) as db:
        require(db.execute("pragma integrity_check").fetchall() == [("ok",)], "sqlite")
        return db.execute("select * from trust order by 1,2,3,4,5,6").fetchall()


def downtime(raw, file):
    d = load(file)
    n = timed = 0
    with closing(manifest_read(raw)) as m:
        for row in m.execute("SELECT * FROM segments WHERE status='COMMITTED'"):
            if row["data_fsync_mono_ns"] > d["stop_end_mono"]:
                continue
            for h, p in read_records(raw / "segments" / row["filename"]):
                if (
                    d["before"] < h["record_seq"] <= d["after"]
                    and h["recv_mono_ns"] >= d["stop_start_mono"]
                    and h["stream_type"] == "ws_message"
                ):
                    n += 1
                    if p not in (b"PONG", b"PING"):
                        obj = json.loads(p)
                        timed += int(
                            any(
                                "timestamp" in x
                                for x in (obj if isinstance(obj, list) else [obj])
                            )
                        )
    require(
        n == d["ws_during_l1_stop"]
        and timed == d["timed_ws_during_l1_stop"]
        and timed > 0,
        "downtime mismatch",
    )
    require(
        d["exit"] == -9 and d["l0_exit"] == d["clean_exit"] == 0, "child exit status"
    )


def verify(name, src, tmp, root):
    work = tmp / name
    raw = work / "raw"
    shutil.copytree(src / "raw", raw)
    dest = work / "derived"
    subprocess.run(
        [sys.executable, "-m", "m2.processor", str(raw), str(dest), "--compact"],
        stdout=subprocess.DEVNULL,
        check=True,
    )
    actual = work / "reports"
    result = build(raw, dest, actual)
    expected = root / "reports" / name
    require(
        {f.name for f in expected.iterdir()} == {f.name for f in actual.iterdir()},
        "file set",
    )
    for f in actual.iterdir():
        require(f.read_bytes() == (expected / f.name).read_bytes(), name + "/" + f.name)
    require(
        load(src / "l0.json")["stats"]["received"] == result["records"],
        name + " ingress",
    )
    if name in ("second", "third"):
        require(
            stable(load(root / "evidence/high" / name / "report.json"))
            == load(actual / "quality.json"),
            name + " Sony offline",
        )
    if name == "seventh":
        require(
            stable(load(src / "online-quality.json")) == load(actual / "quality.json"),
            "Sony online",
        )
        require(
            runs(src / "online.sqlite") == runs(dest / "l1.sqlite"),
            "Sony grade intervals",
        )
        downtime(raw, src / "isolation.json")
    if name == "binance":
        require(
            not result["ws_bytes"] and len(load(src / "l0.json")["blocked"]) == 2,
            "permission evidence",
        )
    return result["records"], result["segments"], result["grades"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("package", type=Path)
    root = p.parse_args().package.resolve()
    verify_files(root)
    with tempfile.TemporaryDirectory() as td:
        base = Path(td)
        previous(root / "baseline.zip", BASE, base / "four")
        previous(base / "four/baseline.zip", ORIGINAL, base / "three")
        with ThreadPoolExecutor(2) as pool:
            jobs = {}
            for name in (
                "second",
                "third",
                "seventh",
                "sixth",
                "fifth",
                "fourth",
                "first",
                "binance",
            ):
                source = (
                    base / "three"
                    if name in ("first", "second", "third")
                    else base / "four" if name in ("fourth", "fifth", "sixth") else root
                )
                jobs[name] = pool.submit(
                    verify, name, source / "evidence" / name, base, root
                )
            for key, job in jobs.items():
                print(key, job.result(), flush=True)
    print("Evidence replay complete. No admission or trial approval.")


if __name__ == "__main__":
    main()
