"""Offline local integrity and quality review of one stopped service session."""

import argparse
import collections
import json
import sqlite3
from pathlib import Path
from m2.audit import audit
from m2.processor import process, metric
from m2.service import atomic
from m2.storage import replay
from budget import report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=Path)
    parser.add_argument("out", type=Path)
    a = parser.parse_args()
    if a.out.exists():
        raise FileExistsError("use a fresh output directory")
    a.out.mkdir(parents=True)
    raw = a.run / "raw"
    result = audit(raw, full_verify=True)
    atomic(a.out / "audit.json", result)
    q = process(raw, a.out / "derived")
    restored = process(raw, a.out / "derived")
    assert all(q[k] == restored[k] for k in q if k != "resources")
    s = json.loads((a.run / "l0.json").read_text())["stats"]
    checks = result["hash_checks"]
    files = result["manifest_coverage_of_physical_final_files"]
    local = dict(
        received=s["received"],
        queue=metric(s["committed"], s["received"], s["received"] - s["committed"]),
        manifest=metric(
            files["numerator"],
            files["denominator"],
            files["unindexed_or_not_committed"],
        ),
        hashes=metric(
            checks["matched"], result["manifest_committed"], checks["failed"]
        ),
        unindexed=result["unindexed_artifacts"],
        unresolved=result["unresolved_unindexed_artifacts"],
        missing=result["missing_committed_files"],
        quarantine=result["quarantined_segments"],
        sessions=result["sessions"],
        checkpoint_equal_excluding_resources=True,
    )
    with sqlite3.connect(a.out / "derived/l1.sqlite") as db:
        local["frames"] = db.execute("select count(*) from frames").fetchone()[0]
        local["intervals"] = db.execute("select count(*) from intervals").fetchone()[0]
        local["history"] = dict(
            db.execute("select kind,count(*) from history group by kind")
        )
    evidence = []
    http = collections.Counter()
    for h, b in replay(raw, mode="exploratory"):
        kind = h["stream_type"]
        if kind == "rest_response_metadata":
            http[json.loads(b)["status"]] += 1
        if kind == "selection":
            d = json.loads(b)
            evidence.append(
                dict(
                    seq=h["record_seq"],
                    utc=h["recv_utc_ns"],
                    plan=d["plan"]["plan_id"],
                    pools=dict(
                        collections.Counter(m["pool"] for m in d["members"].values())
                    ),
                    core=[x["slug"] for x in d["members"].values() if x["pool"] == "A"],
                    missing=d["missing_core"],
                    rejected=len(d["plan"]["rejected_groups"]),
                    more_pages=d["more_pages"],
                )
            )
        if kind in (
            "subscription_sent",
            "resync_requested",
            "connection_open",
            "disconnect",
            "unsubscribe_sent",
            "membership",
            "clock_observation",
            "alert",
        ):
            d = json.loads(b)
            if kind == "membership":
                d = dict(
                    action=d["action"],
                    reason=d["reason"],
                    cid=d["cid"],
                    slug=d["market"]["slug"],
                )
            evidence.append(
                dict(
                    seq=h["record_seq"],
                    utc=h["recv_utc_ns"],
                    kind=kind,
                    conn=h["connection_id"],
                    body=d,
                )
            )
    atomic(a.out / "lifecycle.json", dict(http=dict(http), timeline=evidence))
    local["budget"] = report(a.run, a.out / "derived")
    atomic(a.out / "local.json", local)
    assert not any(
        local[k] for k in ["unindexed", "unresolved", "missing", "quarantine"]
    )
    assert local["frames"] == q["counts"]["records"] == s["committed"] == s["received"]
    assert not checks["failed"] and not checks["unchecked"] and not s["rejected"]
    print(json.dumps(local, indent=2))


if __name__ == "__main__":
    main()
