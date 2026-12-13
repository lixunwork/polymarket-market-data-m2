"""Offline measurement of a stopped raw recording and optional online ledger."""

import argparse, collections, csv, json, sqlite3, time
from pathlib import Path
from contextlib import closing
from m2.storage import manifest_read, read_records, Store
from m2.codec import pack, unpack, COMPRESSED_MAGIC
from m2.timing import rows
from m2.focus import readcsv, load
from m2.service import atomic


def percent(v):
    if not v:
        return dict(n=0)
    a = sorted(v)
    return dict(
        n=len(a),
        p50=a[(len(a) - 1) // 2],
        p95=a[(len(a) * 95 - 1) // 100],
        p99=a[(len(a) * 99 - 1) // 100],
        maximum=a[-1],
    )


def profile(data):
    samples = [json.loads(s) for s in data.read_text().splitlines()]
    totals = collections.Counter()
    for s in samples:
        totals.update(
            {
                k: v
                for k, v in s.items()
                if k.endswith("_ns")
                and k != "oldest_wait_ns"
                or k in ("n", "mirror_full", "mirror_incremental")
            }
        )
    return dict(
        segments=len(samples),
        **totals,
        rps=totals["n"] * 1e9 / totals["total_ns"],
        peak_wal=max(s["wal_bytes"] for s in samples),
        peak_db=max(s["db_bytes"] for s in samples),
        backlog={
            k: max(s[k] or 0 for s in samples)
            for k in (
                "queued",
                "queued_bytes",
                "queued_logical_bytes",
                "oldest_wait_ns",
            )
        },
        final={
            k: samples[-1][k]
            for k in ("seq", "queued", "queued_bytes", "wal_bytes", "db_bytes")
        },
    )


def capacity(raw):
    stats = collections.Counter()
    with closing(manifest_read(raw)) as db:
        start, end = db.execute(
            "select started_utc_ns,ended_utc_ns from sessions"
        ).fetchone()
        stats["seconds"] = (end - start) / 1e9
        for row in db.execute("select * from segments order by rowid"):
            path = raw / "segments" / row["filename"]
            Store.validate(path, row)
            blob = path.read_bytes()
            data = unpack(blob) if blob.startswith(COMPRESSED_MAGIC) else blob
            stats.update(
                records=row["count"], segments=1, logical=len(data), stored=len(blob)
            )
            for level in ("zstd1", "zstd3"):
                then = time.process_time_ns()
                z = pack(data, level)
                stats[level + "_cpu_ns"] += time.process_time_ns() - then
                if data != unpack(z):
                    raise ValueError("round trip")
                stats[level] += len(z)
    return stats


def online(src):
    iso = load(src / "isolation.json")
    samples = [json.loads(s) for s in (src / "segments.jsonl").read_text().splitlines()]
    # First committed sample with no remaining committed backlog after restart,
    # not just the cursor that existed when L1 was restarted.
    lo = iso["stop_start_mono"]
    hi = iso["stop_end_mono"]
    recovered = next(
        (
            s
            for s in samples
            if s["worker"] >= hi and s["seq"] >= iso["after"] and not s["queued"]
        ),
        None,
    )
    before = max((s["seq"] for s in samples if s["mono"] <= lo), default=0)
    initial = samples[0]["worker"]

    def phase(t):
        if t < initial + 10_000_000_000:
            return "startup"
        if t < lo:
            return "normal_before"
        if t < hi:
            return "stopped"
        if not recovered or t < recovered["mono"]:
            return "recovering"
        return "normal_after"

    def headers():
        with closing(manifest_read(src / "raw")) as m:
            for s in m.execute("select * from segments order by rowid"):
                for h, _ in read_records(src / "raw/segments" / s["filename"]):
                    yield h, s

    delta = collections.defaultdict(lambda: collections.defaultdict(list))
    with closing(
        sqlite3.connect(
            (src / "online.sqlite").resolve().as_uri() + "?immutable=1", uri=True
        )
    ) as db:
        for r, (h, s) in zip(rows(db), headers(), strict=True):
            if (
                r[1] != h["record_seq"]
                or r[3] != r[4]
                or h["boot_id"] != r[3]
                or s["segment_id"] != r[2]
            ):
                raise ValueError("identity")
            recv = h["recv_mono_ns"]
            fs = s["data_fsync_mono_ns"]
            done = r[8]
            if not recv <= fs <= done - r[9]:
                raise ValueError("timing order")
            group = phase(recv)
            if group == "normal_before" and done >= lo:
                group = "pre_fault_inflight"
            for k in ([group, "normal"] if group.startswith("normal_") else [group]):
                for kind, d in [
                    ("receive_fsync", fs - recv),
                    ("fsync_apply", done - fs),
                    ("receive_apply", done - recv),
                    ("cpu_path_wall", r[9]),
                ]:
                    delta[k][kind].append(d)
        body = db.execute("select sum(length(body)) from timings").fetchone()[0]
    backlog = {}
    for k in ["startup", "normal_before", "recovering", "normal_after"]:
        part = [s for s in samples if phase(s["mono"]) == k]
        if part:
            backlog[k] = dict(
                samples=len(part),
                end=part[-1]["queued"],
                peak=max(s["queued"] for s in part),
                peak_bytes=max(s["queued_bytes"] for s in part),
                oldest=max(s["oldest_wait_ns"] or 0 for s in part),
            )
    s = load(src / "budget.json")["measured_seconds"]
    stats = iso["l0_stats"]["stats"]
    return dict(
        seconds=s,
        received_s=stats["received"] / s,
        persisted_s=stats["committed"] / s,
        timing_bytes=body,
        before_seq=before,
        cleared=recovered,
        backlog=backlog,
        catchup_s=(recovered["mono"] - hi) / 1e9 if recovered else None,
        catchup_rps=(
            (recovered["seq"] - before) * 1e9 / (recovered["mono"] - hi)
            if recovered
            else None
        ),
        phases_ns={
            k: {n: percent(v) for n, v in groups.items()} for k, groups in delta.items()
        },
    )


def markets(report, seconds):
    pools = collections.defaultdict(collections.Counter)
    for x in readcsv(report / "markets.csv"):
        key = {"A": "core", "B": "related", "C": "ordinary", "D": "ordinary"}.get(
            x["pool"], "unattributed"
        )
        pools[key].update(
            {k: int(x[k]) for k in ["frames", "ws_bytes", "zstd1_bytes", "zstd3_bytes"]}
        )
        pools[key]["markets"] += 1
    for p in pools.values():
        p["zstd1_GB_day"] = p["zstd1_bytes"] * 86400 / seconds / 1e9
    return pools


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("source", type=Path)
    a.add_argument("--reports", type=Path)
    a.add_argument("--online", action="store_true")
    a.add_argument("--profile", type=Path)
    args = a.parse_args()
    info = capacity(args.source / "raw")
    d = dict(compression=info)
    if args.online:
        d.update(online=online(args.source))
    if args.profile:
        d.update(performance=profile(args.profile))
    if args.reports:
        d.update(pools=markets(args.reports, info["seconds"]))
    print(json.dumps(d, indent=2))
