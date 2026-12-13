"""Retrospective exact 16-token coverage. Selection pools and quality grades differ."""

import csv, json, collections, hashlib
from .discovery import periods
from .service import atomic
from .storage import canonical


def readcsv(f):
    with f.open() as s:
        return list(csv.DictReader(s))


def load(f):
    return json.loads(f.read_bytes())


def report(root):
    ctrl = load(root / "controls.json")
    visits = readcsv(root / "subscriptions.csv")
    runs = readcsv(root / "intervals.csv")
    plans = [x for x in ctrl if x["kind"] == "selection"]
    begin = plans[0]["mono"]
    finish = ctrl[-1]["mono"]
    epoch = plans[0]["utc"] - begin
    ids = {}
    for x in ctrl:
        if x["kind"] == "membership":
            m = x["body"]["market"]
            if m["pool"] == "A":
                v = (x["body"]["cid"], sorted(m["outcomes"]))
                if ids.setdefault(m["slug"], v) != v:
                    raise ValueError("ambiguous core")
    by = collections.defaultdict(list)
    cuts = collections.defaultdict(list)
    for x in ctrl:
        if x["kind"] in (
            "disconnect",
            "gap",
            "unsubscribe_attempt",
            "targeted_repair",
            "resync_requested",
        ):
            cuts[x["body"].get("connection", x["conn"])].append(x)
    for r in runs:
        if r["source"] != "polymarket":
            continue
        for k in ("first", "last", "begin_ns", "end_ns"):
            r[k] = int(r[k])
        r["interval_id"] = hashlib.sha256(
            canonical(
                [r[k] for k in ("session", "boot", "source", "conn", "token", "first")]
            )
        ).hexdigest()
        by[r["token"]].append(r)
    for v in visits:
        for k in (
            "request_seq",
            "request_mono",
            "request_utc",
            "snapshot_seq",
            "snapshot_utc",
            "wait_ns",
        ):
            v[k] = int(v[k]) if v[k] else None
        v["snapshot_mono"] = (
            v["request_mono"] + v["wait_ns"] if v["wait_ns"] is not None else None
        )
        v["stop"] = min(
            [finish]
            + [
                x["mono"]
                for x in cuts[v["conn"]]
                if x["seq"] > v["request_seq"]
                and (
                    x["kind"] == "disconnect"
                    or x["kind"] == "unsubscribe_attempt"
                    and v["token"] in x["body"]["assets_ids"]
                )
            ]
        )
    groups = []
    start = begin
    while start < finish:
        stamp = (start + epoch) // 10**9
        end = min(finish, (stamp // 300 + 1) * 300 * 10**9 - epoch)
        legs = {}
        edges = {start, end}
        for slug in periods(stamp):
            cid, tokens = ids.get(
                slug, (None, [slug + "/missing1", slug + "/missing2"])
            )
            for t in tokens:
                subs = [
                    x
                    for x in visits
                    if x["token"] == t
                    and x["request_mono"] < end
                    and x["stop"] >= start
                ]
                rs = sorted(
                    [x for x in by[t] if x["end_ns"] >= start and x["begin_ns"] < end],
                    key=lambda x: x["first"],
                )
                conns = sorted({x["conn"] for x in subs})
                for r in rs:
                    edges.update((r["begin_ns"], r["end_ns"]))
                for v in subs:
                    edges.update(
                        (v["request_mono"], v["snapshot_mono"] or end, v["stop"])
                    )
                bs = [x for x in rs if x["grade"] == "B"]
                legs[t] = dict(
                    condition_id=cid,
                    asset_id=t,
                    slug=slug,
                    connection_id=conns,
                    subscriptions=subs,
                    first_subscription_utc_ns=min(
                        (v["request_utc"] for v in subs), default=None
                    ),
                    first_snapshot_utc_ns=min(
                        (v["snapshot_utc"] for v in subs if v["snapshot_utc"]),
                        default=None,
                    ),
                    reconnects=max(0, len(conns) - 1),
                    repeat_same_socket=len(subs) - len(conns),
                    transitions=[
                        dict(
                            seq=x["seq"],
                            mono=x["mono"],
                            kind=x["kind"],
                            reason=x["body"].get("reason"),
                        )
                        for c in conns
                        for x in cuts[c]
                        if start <= x["mono"] <= end
                        and t
                        in x["body"].get("assets_ids", x["body"].get("tokens", [t]))
                    ],
                    rotations=[
                        x["seq"]
                        for x in ctrl
                        if x["kind"]
                        in ("rotation_decision", "rotation_begin", "preview_begin")
                        and t
                        in set(
                            x["body"].get("old", [])
                            + x["body"].get("new", [])
                            + x["body"].get("added", [])
                        )
                    ],
                    B_begin_ns=min((x["begin_ns"] for x in bs), default=None),
                    B_end_ns=max((x["end_ns"] for x in bs), default=None),
                    C_reasons=sorted({x["reason"] for x in rs if x["grade"] == "C"}),
                    intervals=rs,
                    observed_B_ns=0,
                    loss_ns=collections.Counter(),
                )
        if len(legs) != 16:
            raise ValueError("expected 16 distinct legs")
        points = sorted(t for t in edges if start <= t <= end)
        timeline = []
        longest = gap = joint = strict = split = 0
        hist = collections.Counter()
        causes = collections.Counter()
        for a, b in zip(points, points[1:]):
            dt = b - a
            missing = {}
            active = {}
            qualified = {}
            countA = 0
            for t, leg in legs.items():
                subs = [
                    v
                    for v in leg["subscriptions"]
                    if v["request_mono"] <= a < v["stop"]
                ]
                if not subs:
                    missing[t] = (
                        "disconnected"
                        if any(v["stop"] <= a for v in leg["subscriptions"])
                        else (
                            "rotation_pending" if start != begin else "not_subscribed"
                        )
                    )
                    continue
                if len(subs) != 1:
                    missing[t] = "overlap_ambiguous"
                    continue
                v = subs[0]
                active[t] = v["conn"]
                if not v["snapshot_mono"] or a < v["snapshot_mono"]:
                    missing[t] = (
                        "snapshot_delay" if v["snapshot_mono"] else "unconfirmed"
                    )
                    continue
                seen = [
                    r
                    for r in leg["intervals"]
                    if r["conn"] == v["conn"]
                    and r["begin_ns"] <= a
                    and r["first"] >= v["request_seq"]
                ]
                if not seen:
                    missing[t] = "no_interval"
                    continue
                r = seen[-1]
                if r["grade"] == "C":
                    missing[t] = r["reason"]
                    continue
                if r["end_ns"] < b:
                    missing[t] = "unproven_tail"
                    continue
                if r["grade"] == "A":
                    countA += 1
                if r["grade"] != "B":
                    missing[t] = "not_B"
                    continue
                qualified[t] = r["interval_id"]
                leg["observed_B_ns"] += dt
            for t, why in missing.items():
                legs[t]["loss_ns"][why] += dt
                causes[why] += dt
            split_now = len(set(active.values())) > 1
            if split_now:
                split += dt
            if countA == 16:
                strict += dt
            n = len(missing)
            hist[n] += dt
            if n:
                gap += dt
                longest = max(longest, gap)
            else:
                joint += dt
                gap = 0
            row = dict(
                start=a,
                end=b,
                missing=n,
                loss=missing,
                split=split_now,
                intervals=qualified if not n else {},
            )
            if timeline and all(
                timeline[-1][k] == row[k] for k in ("loss", "split", "intervals")
            ):
                timeline[-1]["end"] = b
            else:
                timeline.append(row)
        duration = end - start
        if sum(hist.values()) != duration or any(
            v["observed_B_ns"] + sum(v["loss_ns"].values()) != duration
            for v in legs.values()
        ):
            raise ValueError("coverage accounting")
        groups.append(
            dict(
                start_ns=start,
                end_ns=end,
                begin_utc_estimate=start + epoch,
                planned_ns=duration,
                joint_B_ns=joint,
                joint_A_ns=strict,
                B_ratio=joint / duration,
                A_ratio=strict / duration,
                missing_count_ns=dict(hist),
                max_gap_ns=longest,
                split_ns=split,
                lost_token_ns=dict(causes),
                tokens=legs,
                timeline=timeline,
            )
        )
        start = end
    atomic(root / "focus16.json", groups)
    with (root / "focus16.csv").open("w", newline="") as f:
        w = None
        for i, g in enumerate(groups):
            for t, v in g["tokens"].items():
                line = dict(
                    group=i + 1,
                    **{
                        k: (
                            json.dumps(z, ensure_ascii=False)
                            if isinstance(z, (list, dict))
                            else z
                        )
                        for k, z in v.items()
                        if k not in ("subscriptions", "intervals", "transitions")
                    },
                )
                if not w:
                    w = csv.DictWriter(f, fieldnames=line.keys())
                    w.writeheader()
                w.writerow(line)
    return groups
