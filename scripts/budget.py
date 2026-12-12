"""Allocated bytes and wall-time projection, never an assertion about daily production traffic."""

import json, shutil, sys
from pathlib import Path
from m2.storage import manifest_read


def allocated(path):
    return sum(p.stat().st_blocks * 512 for p in path.rglob("*") if p.is_file())


def report(run, out):
    with manifest_read(run / "raw") as db:
        row = db.execute("select started_utc_ns,ended_utc_ns from sessions").fetchall()
    if len(row) != 1 or not row[0][1]:
        raise ValueError("one closed session required")
    seconds = (row[0][1] - row[0][0]) / 1e9
    sizes = {"L0": allocated(run / "raw"), "L1": allocated(out)}
    free = shutil.disk_usage(run).free
    reserve = 32_212_254_720
    return dict(
        scope="sample wall-time projection only. Excludes additional services, OS and future traffic changes",
        measured_seconds=seconds,
        observed_allocated=sizes,
        free_at_report=free,
        reserve=reserve,
        estimated={
            d: dict(
                growth_bytes=round(sum(sizes.values()) * 86400 * d / seconds),
                minimum_free_bytes=reserve
                + round(sum(sizes.values()) * 86400 * d / seconds),
            )
            for d in (1, 14, 30)
        },
        actual_full_day_bytes=None,
    )


if __name__ == "__main__":
    print(json.dumps(report(Path(sys.argv[1]), Path(sys.argv[2])), indent=2))
