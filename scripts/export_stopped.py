"""Copy one stopped Sony diagnostic to a fresh review directory, including WAL commits."""
import argparse
import contextlib
import csv
import gzip
import json
import shutil
import sqlite3
from pathlib import Path
from m2.audit import audit
from m2.service import atomic


def export(check, out):
    run = check / "run"
    raw = run / "raw"
    stats = json.loads((run / "l0.json").read_text())
    if stats["phase"] != "stopped" or stats["failure"]:
        raise ValueError("require stopped healthy L0")
    out.mkdir(mode=0o700)
    dest = out / "raw"
    dest.mkdir()
    with contextlib.closing(sqlite3.connect((raw / "manifest.sqlite").resolve().as_uri()+"?mode=ro", uri=True)) as src, \
         contextlib.closing(sqlite3.connect(dest / "manifest.sqlite")) as dst:
        src.execute("BEGIN")
        src.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
        if dst.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError("inconsistent manifest")
        for table in ("segments", "sessions", "issues"):
            sql = f"SELECT rowid,* FROM {table} ORDER BY rowid"
            if list(src.execute(sql)) != list(dst.execute(sql)):
                raise ValueError("row mismatch " + table)
    shutil.copytree(raw / "segments", dest / "segments")
    result = audit(dest, full_verify=True)
    if (result["active_sessions"] or result["unindexed_artifacts"]
            or result["missing_committed_files"] or result["duplicate_final_and_partial"]
            or result["quarantined_segments"] or not result["manifest_committed"]
            or result["hash_checks"]["matched"] != result["manifest_committed"]
            or sum(s["committed_records_claimed"] for s in result["sessions"]) != stats["stats"]["received"]):
        raise ValueError("incomplete manifest")
    atomic(out / "export-audit.json", result)
    for f in [*check.glob("*.json"), *run.glob("*.json"), *run.glob("*.log")]:
        shutil.copyfile(f, out / f.name)
    for f in (run / "derived").glob("*.json"):
        shutil.copyfile(f, out / ("online-" + f.name))
    for f in (check / "offline").glob("*.json"):
        shutil.copyfile(f, out / f.name)
    quality = check / "offline/derived/quality.json"
    if quality.exists():
        shutil.copyfile(quality, out / "quality.json")
    db = run / "derived/l1.sqlite"
    if db.exists():
        with contextlib.closing(sqlite3.connect(db.resolve().as_uri()+"?mode=ro", uri=True)) as src, \
             gzip.open(out / "online-frames.csv.gz", "wt", compresslevel=1, newline="") as stream:
            cur = src.execute("SELECT * FROM frames ORDER BY session,seq")
            writer = csv.writer(stream)
            if src.execute("select mode from profile").fetchone()[0]=="compact":
                from m2.timing import COLUMNS, rows
                writer.writerow(COLUMNS)
                writer.writerows(rows(src))
            else:
                writer.writerow([c[0] for c in cur.description])
                writer.writerows(cur)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("check", type=Path)
    p.add_argument("out", type=Path)
    args = p.parse_args()
    export(args.check, args.out)
