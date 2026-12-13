"""Verify the delivery, then rebuild all diagnostic tables on disposable raw copies."""

import argparse
import csv
import gzip
import hashlib
import shutil
import tempfile
import zipfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import forensics
from phase4_tables import OLD, NEW, generate
from m2.codec import libzstd
from verify_delivery import verify_files, verify_group, stable, load, require

BASE = "9112ce18e85699c92375bf272ca1b3d479d7fc44f2ab0ddebdf2b73e11ae3f20"


def compare(src, dst, expected):
    if src.name in NEW:
        stats = verify_group(src, dst)
    else:
        shutil.copytree(src / "raw", dst / "raw")
        stats = dict(
            records=load(src / "l0.json")["stats"]["received"],
            segments=load(src / "audit.json")["manifest_committed"],
        )
    forensics.run(dst, dst / "reconstructed")
    rebuilt = dst / "reconstructed"
    require(
        {x.name for x in rebuilt.iterdir()} == {x.name for x in expected.iterdir()},
        src.name + " files",
    )
    for path in expected.iterdir():
        new = rebuilt / path.name
        if path.name == "quality.json":
            q = stable(load(new))
            ok = q == stable(load(path)) == stable(load(src / path.name))
            require(q["counts"]["records"] == stats["records"], src.name + " records")
        elif path.suffix == ".csv":

            def rows(f):
                with f.open(newline="") as fp:
                    return sorted(csv.reader(fp))

            ok = rows(new) == rows(path)
        elif path.suffix == ".gz":
            ok = gzip.decompress(new.read_bytes()) == gzip.decompress(path.read_bytes())
        else:
            ok = load(new) == load(path)
        require(ok, str(path))
    summary = load(rebuilt / "summary.json")
    require(
        not summary["valid"] and summary["strict"] == "BLOCKED", src.name + " validity"
    )
    if src.name in NEW:
        for level in (1, 3):
            b = load(src.parent / "bench" / f"{src.name}-zstd{level}.json")
            require(
                b["bytes"] == summary["ws_bytes"]
                and b["count"] == stats["ws"]
                and b["mismatches"] == 0,
                src.name + " benchmark",
            )
    return dict(stats, points=summary["same_epoch"], valid_intervals=0)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("root", type=Path)
    root = p.parse_args().root.resolve()
    verify_files(root)
    print("libzstd", libzstd().ZSTD_versionString().decode(), flush=True)
    original = root / "baseline.zip"
    require(
        hashlib.sha256(original.read_bytes()).hexdigest() == BASE, "original review SHA"
    )
    with zipfile.ZipFile(original) as archive:
        quality, performance = generate(root, archive)
        for name, tables in [("QUALITY.md", quality), ("PERFORMANCE.md", performance)]:
            require(tables in (root / name).read_text(encoding="utf8"), name)
    print("report tables verified", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        with zipfile.ZipFile(original) as archive:
            archive.extractall(base / "previous")
        verify_files(base / "previous")
        with ProcessPoolExecutor(max_workers=2) as pool:
            jobs = {}
            for name in OLD + NEW:
                source = base / "previous" if name in OLD else root
                jobs[name] = pool.submit(
                    compare,
                    source / "evidence" / name,
                    base / name,
                    root / "results" / name,
                )
            for name, job in jobs.items():
                print(name, job.result(), flush=True)


if __name__ == "__main__":
    main()
