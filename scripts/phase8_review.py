"""Verify online vs offline, then assess a stopped isolated recording."""

import argparse, collections, json, sqlite3, tempfile, shutil
from contextlib import closing
from pathlib import Path
from m2.focus import report, load
from m2.readiness import (
    coverage,
    budget,
    evaluate_alert_semantics,
    evaluate_core16_quality,
    evaluate_full_depth,
    evaluate_source_integrity,
    GiB,
)
from m2.monitor import release_status
from m2.service import atomic
from verify_phase7 import check_windows
from verify_phase6 import process, online
from phase6_review import build
from p7_measure import profile, capacity, online as latency, markets, percent


def evaluate(src, dest, guard, tests):
    with tempfile.TemporaryDirectory() as temp:
        w = Path(temp)
        raw = w / "raw"
        shutil.copytree(src / "raw", raw)
        dbpath = w / "offline"
        process(raw, dbpath)
        summary = build(raw, dbpath, dest)
        groups = report(dest)
        with closing(sqlite3.connect(dbpath / "l1.sqlite")) as db:
            check_windows(db, groups)
        online(src, raw, dbpath, w)
    return assess(src, dest, summary, groups, guard, tests)


def assess(src, dest, summary, groups, guard, tests):
    l0 = load(src / "l0.json")
    b = load(src / "online-l1.json")
    iso = load(src / "isolation.json")
    audit = load(src / "export-audit.json")
    selected = coverage(groups)
    compress = capacity(src / "raw")
    perf = profile(src / "segments.jsonl")
    lag = latency(src)
    by_pool = markets(dest, compress["seconds"])
    logs = [
        json.loads(line.split("M2 HEALTH ", 1)[1])
        for line in (src / "monitor.log").read_text().splitlines()
        if "M2 HEALTH " in line
    ]
    metrics = [json.loads(s) for s in (src / "segments.jsonl").read_text().splitlines()]
    # Catchup from the restart until first observed zero, not the old high-water mark.
    hi = iso["stop_end_mono"]
    lo = iso["stop_start_mono"]
    clear = lag["cleared"]

    def phase(s):
        if s["mono"] < metrics[0]["worker"] + 10**10:
            return "startup"
        if s["mono"] < lo:
            return "live_before"
        if not clear or s["mono"] <= clear["mono"]:
            return "recovery"
        return "live_after"

    phases = {}
    for k in ("startup", "live_before", "recovery", "live_after"):
        rows = [s for s in metrics if phase(s) == k]
        if not rows:
            continue
        n = sum(s["n"] for s in rows)
        phases[k] = dict(
            n=n,
            busy_rps=n * 1e9 / sum(s["total_ns"] for s in rows),
            queued=percent([s["queued"] for s in rows]),
            bytes=percent([s["queued_bytes"] for s in rows]),
            empty_samples=sum(s["queued"] == 0 for s in rows),
            end=rows[-1]["queued"],
        )
    # Include the actual stopped DB, WAL margin and additional service logs.
    other = sum(x.stat().st_size for x in src.glob("*.log"))
    disk = budget(load(src / "budget.json"), perf["peak_wal"], other)
    g = load(guard)
    # A scheduled stop may produce additional heartbeat alerts while isolation
    # audits the stopped database. Preserve these separately, never backfill.
    drain = [x for x in logs if x.get("l0_phase") == "stopping"]
    active = [
        x
        for x in logs
        if x["utc_ns"] < l0["utc_ns"] and x.get("l0_phase") != "stopping"
    ]
    terminal = [x for x in logs if x["utc_ns"] >= l0["utc_ns"]]
    monitor_ok = (
        bool(active)
        and all(
            (
                (
                    x.get("operational_alerts") == []
                    and "L0 stopping" in x.get("lifecycle_alerts", [])
                )
                or x.get("operational_alerts") == ["L0 stopping"]
            )
            and active[-1]["utc_ns"] < x["utc_ns"] < l0["utc_ns"]
            for x in drain
        )
        and all("L0 stopped" not in x["alerts"] for x in active)
        and all(
            "L0 stopped" in x["alerts"] and x["l1_seq"] == x["l0_committed"]
            for x in terminal
        )
        and len(logs) >= 3
        and all(x.get("session") == l0["session"] for x in logs)
        and all(0 < y["utc_ns"] - x["utc_ns"] < 15e9 for x, y in zip(logs, logs[1:]))
        and active[-1].get("engineering_live_ok") is True
        and 0 <= l0["utc_ns"] - (drain or active)[-1]["utc_ns"] < 15e9
        and (
            l0.get("stopping_since_ns") is None
            or 0 <= l0["utc_ns"] - l0["stopping_since_ns"] < 15e9
        )
        and not l0["alerts"]
        and not l0["blocked"]
    )
    stats = l0["stats"]
    n = stats["received"]
    phases_ok = all(
        k in phases
        and phases[k]["busy_rps"] > lag["received_s"]
        and phases[k]["empty_samples"] > 0
        for k in ("live_before", "live_after")
    )
    final = perf["final"]
    checks = dict(
        l0=n > 0
        and n == stats["committed"] == summary["records"]
        and stats["rejected"] == 0
        and not summary["unresolved"]
        and not audit["issues"]
        and audit["hash_checks"]["matched"]
        == summary["segments"]
        == audit["manifest_committed"],
        replay=iso["unique_l1_rows"] == b["seq"] == n == final["seq"]
        and l0["session"] == b["session"],
        isolation=iso["timed_ws_during_l1_stop"] > 0
        and iso["after"] > iso["before"]
        and iso["exit"] == -9,
        drain=bool(clear)
        and final["queued"] == final["queued_bytes"] == 0
        and lag["catchup_rps"] > lag["received_s"],
        monitor=monitor_ok,
        disk=disk["six_hours"]["shortfall"] == 0 and disk["free"] >= 36 * GiB,
        disk_stop=g["reserve"] >= 30 * GiB
        and g["states"] == [["FAILED", "disk safety reserve"], ["CLOSED", None]]
        and g["rejected_after_stop"]
        and g["verified"] == dict(matched=1, failed=0, unchecked=0),
        stable_load=phases_ok and lag["persisted_s"] == lag["received_s"],
        core=selected["B_ns"] > 0 and all(ep["B_ns"] > 0 for ep in selected["epochs"]),
        stop=iso["l0_exit"] == iso["clean_exit"] == 0
        and l0["phase"] == "stopped"
        and not l0["failure"]
        and stats["received"] == stats["admitted"]
        and not l0["queued"]
        and not l0["queued_bytes"],
        reconnect=any(
            "test_ws_transport_limit_and_real_reconnect " in l and l.endswith("... ok")
            for l in tests.read_text().splitlines()
        )
        and tests.read_text().strip().endswith("OK"),
    )
    full_depth_eval = evaluate_full_depth(b["rest_checks"])
    alert_semantics = evaluate_alert_semantics(logs, l0, clean_stop=checks["stop"])
    source_integrity_report = evaluate_source_integrity(
        audit, l0, summary, b.get("rest_checks")
    )
    core16_report = evaluate_core16_quality(selected)
    strict = dict(
        A_events=(b["strict_events"]["ratio"] or 0) >= 0.8,
        A_joint=selected["A_ns"] >= 0.90 * selected["planned_ns"],
        quotes=(b["quote_checks"]["ratio"] or 0) >= 0.999,
        full_depth=full_depth_eval["FULL_DEPTH_PASSED"],
        no_C=not summary["grades"]["C"],
        source_integrity=source_integrity_report["STRICT_SOURCE_INTEGRITY_PASSED"],
        all_alerts_clear=alert_semantics["all_alerts_clear"],
    )
    result = dict(
        gates=release_status(checks, strict),
        full_depth=full_depth_eval,
        alert_semantics=alert_semantics,
        source_integrity_report=source_integrity_report,
        core16_report=core16_report,
        coverage=selected,
        budget=disk,
        compression=compress,
        pools=by_pool,
        online=lag,
        processing=perf,
        service_phases=phases,
        health_samples=logs,
        after_stop_samples=len(terminal),
        alert_counts=collections.Counter(x for r in logs for x in r["alerts"]),
    )
    atomic(dest / "assessment.json", result)
    print(json.dumps(result["gates"]))
    return result


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    for key in ("source", "dest", "guard", "tests"):
        a.add_argument(key, type=Path)
    args = a.parse_args()
    evaluate(args.source, args.dest, args.guard, args.tests)
