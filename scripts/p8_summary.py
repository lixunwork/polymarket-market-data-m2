"""Auditable cross-run views. Terminal state, per-run gates and full-denominator totals."""

import argparse, collections, json, sqlite3
from pathlib import Path
from contextlib import closing
from m2.focus import load
from m2.service import atomic
from p7_measure import profile


def detail(source, report):
    a = load(report / "assessment.json")
    c = load(report / "controls.json")
    epochs = a["coverage"]["epochs"]
    sub = {
        v["conn"]
        for g in load(report / "focus16.json")
        for t in g["tokens"].values()
        for v in t["subscriptions"]
    }
    events = [
        dict(
            seq=x["seq"],
            kind=x["kind"],
            mono=x["mono"],
            conn=x["conn"],
            core_socket=x["conn"] in sub,
            reason=x["body"].get("reason"),
            confirmation=x["body"].get("confirmation"),
        )
        for x in c
        if x["kind"]
        in (
            "disconnect",
            "connection_open",
            "rotation_begin",
            "rotation_decision",
            "preview_begin",
            "preview_end",
            "alert",
            "alert_resolved",
        )
    ]
    with closing(
        sqlite3.connect(
            (source / "online.sqlite").resolve().as_uri() + "?immutable=1", uri=True
        )
    ) as db:
        dbsizes = dict(
            pages=db.execute("pragma page_count").fetchone()[0],
            page_bytes=db.execute("pragma page_size").fetchone()[0],
            free_pages=db.execute("pragma freelist_count").fetchone()[0],
            history_payload=db.execute(
                "select sum(length(cast(data as blob))) from history"
            ).fetchone()[0],
            timing_payload=db.execute(
                "select sum(length(body)) from timings"
            ).fetchone()[0],
            restart_payload=db.execute(
                "select sum(length(body)) from restart"
            ).fetchone()[0],
        )
        require = db.execute("pragma integrity_check").fetchall()
        if require != [("ok",)]:
            raise ValueError(require)
        if (
            db.execute("select count(*) from timings").fetchone()[0]
            != a["compression"]["segments"]
        ):
            raise ValueError("segment timing coverage")
    samples = [
        json.loads(s) for s in (source / "segments.jsonl").read_text().splitlines()
    ]
    batches = collections.Counter(s.get("segments_in_commit", 1) for s in samples)
    first = load(source / "isolation.json")["first_status"]
    iso = load(source / "isolation.json")
    lag = a["online"]
    return dict(
        events=events,
        db_pages_bytes=dbsizes,
        commits_by_segments={str(k): v for k, v in batches.items()},
        sampled_segments=sum(k * v for k, v in batches.items()),
        input_rps=lag["received_s"],
        stopped_received_per_s=lag["phases_ns"]["stopped"]["receive_apply"]["n"]
        * 1e9
        / (iso["stop_end_mono"] - iso["stop_start_mono"]),
        recovery_received_per_s=(
            lag["phases_ns"]["recovering"]["receive_apply"]["n"] / lag["catchup_s"]
            if lag["catchup_s"]
            else None
        ),
        recovery_processed_per_s=lag["catchup_rps"],
        gates=a["gates"],
        core_epochs=len(epochs),
        worker_stats=[
            {k: x[k] for k in ("peak_rss_kib", "cpu_s", "seq")}
            for x in (first, iso["last_status"])
        ],
    )


def totals(base):
    views = {}
    data = []
    for name in ("tenth", "eleventh"):
        r = base / "reports" / name
        views[name] = detail(base / "evidence" / name, r)
        data.append(load(r / "assessment.json"))
    planned = sum(s["coverage"]["planned_ns"] for s in data)
    joint = sum(s["coverage"]["B_ns"] for s in data)
    return dict(
        runs=views,
        planned_ns=planned,
        joint_B_ns=joint,
        B_ratio=joint / planned,
        joint_A_ns=sum(s["coverage"]["A_ns"] for s in data),
        records=sum(s["compression"]["records"] for s in data),
        ENGINEERING_TRIAL_READY=all(
            s["gates"]["ENGINEERING_TRIAL_READY"] for s in data
        ),
        STRICT_RESEARCH_READY=all(s["gates"]["STRICT_RESEARCH_READY"] for s in data),
        strict_release=all(s["gates"]["STRICT_RESEARCH_READY"] for s in data),
        scope="both short runs must pass separately; no authority to start",
        benchmarks={
            k: profile(base / "evidence" / k)
            for k in (
                "old.jsonl",
                "new.jsonl",
                "timed/segments.jsonl",
                "finaltimed/segments.jsonl",
            )
        },
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("base", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    atomic(args.output, totals(args.base))
