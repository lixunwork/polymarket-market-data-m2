"""Final, retrospective interval and reclassification checks for a stopped session."""

import argparse, collections, json, sqlite3
from contextlib import closing
from pathlib import Path
from m2.trust import window, daily
from m2.storage import replay
from m2.service import atomic
from m2.timing import rows
from phase5_review import build as previous
from verify_delivery import load, require


def coverage(ctrl, runs, end, q):
    # Sweep recorded changes only. Pair legs must share a connection. A
    # missing core market prevents full focus coverage, even if never joined.
    points = collections.defaultdict(list)
    points[end]
    for r in runs:
        if (
            r["grade"] != "C"
            and r["source"] == "polymarket"
            and r["begin_ns"] < r["end_ns"]
        ):
            for k, d in [("begin_ns", 1), ("end_ns", -1)]:
                points[r[k]].append((r["token"], r["conn"], d))
    for c in ctrl:
        if c["kind"] in ("membership", "selection"):
            points[c["mono"]].append(c)
    prev = None
    live = collections.defaultdict(collections.Counter)
    members = {}
    focus = set()
    total = joint = paired = full = 0
    for now, ops in sorted(points.items()):
        if prev is not None:
            dt = now - prev
            total += dt * len(members)
            qualified = set()
            for m in members.values():
                legs = list(m["outcomes"])
                if len(legs) == 2 and live[legs[0]] & live[legs[1]]:
                    qualified.add(m["slug"])
            paired += dt * len(qualified)
            if focus:
                joint += dt
                if focus <= qualified:
                    full += dt
        for op in ops:
            if isinstance(op, tuple):
                token, conn, delta = op
                live[token][conn] += delta
            else:
                b = op["body"]
                if op["kind"] == "selection":
                    focus = {
                        m["slug"]
                        for m in b["members"].values()
                        if m["pool"] in ("A", "B")
                    } | set(b["missing_core"])
                elif b["action"] == "exit":
                    members.pop(b["cid"], None)
                else:
                    members[b["cid"]] = b["market"]
        prev = now
    require(
        total == q["condition_time_ns"]["denominator"]
        and joint == q["joint_focus_ns"]["denominator"],
        "coverage denominator",
    )
    return dict(
        condition_ns=total,
        explore_pair_ns=paired,
        strict_pair_ns=q["condition_time_ns"]["numerator"],
        joint_ns=joint,
        explore_joint_ns=full,
        strict_joint_ns=q["joint_focus_ns"]["numerator"],
    )


def intersect(a, b):
    return [(max(x, y), min(z, w)) for x, z in a for y, w in b if max(x, y) < min(z, w)]


def rotations(cuts, ctrl, runs, heads, end):
    for x in cuts:
        proofs = x["snapshots"]
        if not proofs:
            x["coverage"] = None
            continue
        start = heads[max(v["snapshot_seq"] for v in proofs.values())]["recv_mono_ns"]
        conns = {v["conn"] for v in proofs.values()}
        stop = min(
            [end]
            + [
                r["mono"]
                for r in ctrl
                if r["kind"] == "disconnect"
                and r["conn"] in conns
                and r["mono"] >= start
            ]
        )
        x.update(
            confirmed_mono=start,
            observed_end_mono=stop,
            observed_ns=stop - start,
            confirmed_tokens=len(proofs),
        )
        x["coverage"] = {}
        for grade in ("B", "A"):
            spans = [(start, stop)]
            by = {}
            for t, proof in proofs.items():
                rs = [
                    (r["begin_ns"], r["end_ns"])
                    for r in runs
                    if r["source"] == "polymarket"
                    and r["token"] == t
                    and r["conn"] == proof["conn"]
                    and r["grade"] == grade
                ]
                spans = intersect(spans, rs)
                by[t] = dict(
                    conn=proof["conn"],
                    at_confirmation=any(a <= start <= b for a, b in rs),
                    ns=sum(b - a for a, b in intersect([(start, stop)], rs)),
                )
            x["coverage"][grade] = dict(
                at_confirmation=sum(v["at_confirmation"] for v in by.values()),
                entering_at_confirmation=sum(
                    by[t]["at_confirmation"] for t in x["entering"]
                ),
                joint_ns=sum(b - a for a, b in spans),
                intervals=spans,
                tokens=by,
            )
    return cuts


def build(raw, dest, out):
    result = previous(raw, dest, out)
    q = load(out / "quality.json")
    ctrl = load(out / "controls.json")
    cuts = load(out / "rotation.json")
    with closing(
        sqlite3.connect((dest / "l1.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    ) as db:
        db.row_factory = sqlite3.Row
        conflicts = [
            json.loads(x[0])
            for x in db.execute("select detail from conflicts order by detected,token")
        ]
        runs = [dict(r) for r in db.execute("select * from trust order by first,token")]
        b = db.execute(
            "select coalesce(sum(n),0) from evidence_groups where revoked_at is null"
        ).fetchone()[0]
        require(b == result["grades"]["B"], "group totals")
        for g in "ABC":
            require(
                sum(c["polymarket." + g] for c in daily(db).values())
                == result["grades"][g],
                "daily totals",
            )
        require(all(r[6] == "offline" for r in rows(db)), "replay timing label")
        wanted = {v["snapshot_seq"] for x in cuts for v in x["snapshots"].values()}
        wanted.update(x[k] for x in conflicts for k in ("prior", "seq"))
        heads = {}
        for h, _ in replay(raw, mode="exploratory"):
            if h["record_seq"] in wanted:
                heads[h["record_seq"]] = h
        end = h["recv_mono_ns"]
        for x in conflicts:
            a, z = heads[x["prior"]], heads[x["seq"]]
            x["elapsed_ns"] = z["recv_mono_ns"] - a["recv_mono_ns"]
            for explore in (False, True):
                try:
                    window(
                        db,
                        a["session_id"],
                        a["boot_id"],
                        [("polymarket", x["conn"], x["token"])],
                        a["recv_mono_ns"],
                        z["recv_mono_ns"],
                        explore=explore,
                    )
                except ValueError as exc:
                    require(
                        str(exc) == "not covered by one permitted run",
                        "unexpected refusal",
                    )
                else:
                    raise ValueError("admitted conflict")
            x.update(strict=False, explore=False)
        passed = 0
        for r in runs:
            if r["grade"] == "B" and r["begin_ns"] < r["end_ns"]:
                window(
                    db,
                    r["session"],
                    r["boot"],
                    [(r["source"], r["conn"], r["token"])],
                    r["begin_ns"],
                    r["end_ns"],
                    explore=True,
                )
                passed += 1
        result.update(
            coverage=coverage(ctrl, runs, end, q),
            conflicts=len(conflicts),
            differences=sum(len(x["change"]) for x in conflicts),
            positive_windows=passed,
            revoked=sum(x["revoked_events"] for x in conflicts),
        )
        atomic(out / "conflicts.json", conflicts)
        atomic(out / "rotation.json", rotations(cuts, ctrl, runs, heads, end))
        atomic(out / "summary.json", result)
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for k in ("raw", "derived", "output"):
        parser.add_argument(k, type=Path)
    a = parser.parse_args()
    print(build(a.raw, a.derived, a.output))
