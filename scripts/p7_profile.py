"""Deterministic input slice for inspecting L1 CPU hotspots (timings vary by host)."""

import cProfile, sqlite3, pstats, tempfile, argparse
from pathlib import Path
from contextlib import closing
from m2.processor import Processor
from m2.storage import manifest_read

a = argparse.ArgumentParser()
a.add_argument("raw", type=Path)
args = a.parse_args()
with (
    tempfile.TemporaryDirectory() as d,
    closing(sqlite3.connect(Path(d) / "l1.sqlite")) as db,
    closing(manifest_read(args.raw)) as m,
):
    p = Processor(db, True)
    profile = cProfile.Profile()
    for r in m.execute("select rowid,* from segments order by rowid limit 19"):
        profile.runcall(p.segment, args.raw, r)
    pstats.Stats(profile).strip_dirs().sort_stats("tottime").print_stats(25)
    pstats.Stats(profile).strip_dirs().sort_stats("cumtime").print_stats(100)
