"""Post-run evidence only. Reconstruct with m2.processor --compact first."""

import argparse, collections, csv, json, sqlite3
from pathlib import Path
from contextlib import closing
from m2.audit import audit
from m2.codec import unpack
from m2.storage import replay
from m2.service import atomic
from m2.trust import daily
from m2.rest_records import RestJoin
from forensics import Traffic, csvout
from verify_delivery import require, load, stable


def build(raw, derived, out):
    out.mkdir(parents=True)
    a = audit(raw, full_verify=True)
    require(
        not a["active_sessions"]
        and len(a["sessions"]) == 1
        and not a["unindexed_artifacts"]
        and a["hash_checks"]["matched"] == a["manifest_committed"]
        and not a["quarantined_segments"]
        and a["sessions"][0]["state"] == "CLOSED",
        "unclean dataset",
    )
    q = load(derived / "quality.json")
    grades = q["grades"]
    count = q["counts"]["records"]
    require(count == a["sessions"][0]["recorded_receive_count"], "record total")
    require(
        q["strict_events"]["denominator"]
        == sum(grades.get("polymarket." + g, 0) for g in "ABC"),
        "grade total",
    )
    require(
        not grades.get("polymarket.A", 0) and not q["strict_events"]["numerator"],
        "unproven source",
    )
    atomic(out / "quality.json", stable(q))
    with closing(
        sqlite3.connect(
            (derived / "l1.sqlite").resolve().as_uri() + "?mode=ro", uri=True
        )
    ) as db:
        db.row_factory = sqlite3.Row
        days = daily(db)
        require(sum(d["records"] for d in days.values()) == count, "daily count")
        atomic(out / "daily.json", dict(utc=days, partial=True))
        runs = [
            dict(row)
            for row in db.execute(
                "select * from trust order by session,source,conn,token,first"
            )
        ]
        checks = {}
        for (blob,) in db.execute("select data from history where kind='depth_check'"):
            point = json.loads(unpack(blob) if isinstance(blob, bytes) else blob)
            checks[point["rest_record_seq"]] = point
        confirmations = {}
        for row in db.execute(
            "select seq,observed_ns,subject,data from history where kind='snapshot_confirmation' order by seq"
        ):
            v = json.loads(unpack(row[3]) if isinstance(row[3], bytes) else row[3])
            confirmations[row[0], v["conn"], row[2]] = row[1]
        require(len(confirmations) == q["subscriptions"]["numerator"], "snapshot count")
    csvout(out / "intervals.csv", runs)
    tokens = collections.defaultdict(collections.Counter)
    identity = {}
    for r in runs:
        stat = tokens[r["token"]]
        require(
            r["last"] >= r["first"] and r["end_ns"] >= r["begin_ns"],
            "invalid boundaries",
        )
        stat[r["grade"]] += r["events"]
        stat[r["grade"] + "_runs"] += 1
        stat[r["grade"] + "_ns"] += r["end_ns"] - r["begin_ns"]
    ctrls = []
    visits = []
    active = {}
    removed = {}
    retirements = []
    rest = []
    pending = {}
    traffic = Traffic()
    total = 0
    join = RestJoin()
    for h, p in replay(raw, mode="exploratory"):
        conn = h["connection_id"]
        seq = h["record_seq"]
        src = h["source"]
        kind = h["stream_type"]
        ob = join.consume(h, p)
        if kind == "rest_request":
            data = dict(
                seq=seq,
                utc=h["recv_utc_ns"],
                source=src,
                url=json.loads(p)["url"],
                status=None,
                elapsed_ns=None,
                error="",
                response_seq=None,
            )
            rest.append(data)
            pending[conn] = (h["recv_mono_ns"], data)
        if conn in pending and (kind == "gap" or ob):
            then, info = pending.pop(conn)
            info.update(
                elapsed_ns=(ob.header if ob else h)["recv_mono_ns"] - then,
                status=ob.status if ob else None,
                response_seq=ob.header["record_seq"] if ob else None,
                error=(
                    json.loads(p).get("detail", "gap")
                    if not ob
                    else ob.raw.decode()[:500] if ob.status >= 400 else ""
                ),
            )
        if kind in (
            "rest_request",
            "rest_response",
            "rest_response_metadata",
            "heartbeat_attempt",
        ):
            continue
        if kind == "ws_message":
            if src != "polymarket":
                continue
            obj = [] if p in (b"PING", b"PONG") else json.loads(p)
            events = obj if isinstance(obj, list) else [obj]
            traffic.record(p, events)
            total += len(p)
            for e in events:
                for t in {v.get("asset_id") for v in e.get("price_changes", [e])}:
                    key = (conn, t)
                    if key in removed:
                        removed[key]["post_write_events"] += 1
                    if (seq, conn, t) in confirmations and key in active:
                        v = active[key]
                        if not v["snapshot_seq"]:
                            v.update(
                                snapshot_seq=seq,
                                snapshot_utc=h["recv_utc_ns"],
                                wait_ns=h["recv_mono_ns"] - v["request_mono"],
                            )
                            tokens[t]["confirmed"] += 1
            continue
        try:
            body = json.loads(p)
        except ValueError:
            continue
        ctrls.append(
            dict(
                seq=seq,
                conn=conn,
                source=src,
                kind=kind,
                utc=h["recv_utc_ns"],
                mono=h["recv_mono_ns"],
                body=body,
            )
        )
        if kind == "membership":
            traffic.member(body, h["recv_mono_ns"])
            for t in body["market"]["outcomes"]:
                identity[t] = body["cid"]
                tokens[t]["planned"] = 1
        if kind == "subscription_attempt":
            for t in body["assets_ids"]:
                removed.pop((conn, t), None)
                v = dict(
                    conn=conn,
                    token=t,
                    request_seq=seq,
                    request_utc=h["recv_utc_ns"],
                    request_mono=h["recv_mono_ns"],
                    operation=body.get("operation", "open"),
                    snapshot_seq=None,
                    snapshot_utc=None,
                    wait_ns=None,
                )
                active[conn, t] = v
                visits.append(v)
                tokens[t]["requested"] += 1
        if kind == "unsubscribe_attempt":
            for t in body["assets_ids"]:
                active.pop((conn, t), None)
                v = dict(
                    conn=conn,
                    token=t,
                    attempt_seq=seq,
                    written_seq=None,
                    post_write_events=0,
                    disconnect=None,
                    ack="UNPROVEN",
                )
                retirements.append(v)
        if kind == "unsubscribe_sent":
            for v in retirements:
                if v["conn"] == conn and not v["written_seq"]:
                    v["written_seq"] = seq
                    removed[conn, v["token"]] = v
        if kind == "disconnect":
            for v in retirements:
                if v["conn"] == conn:
                    v["disconnect"] = seq
    require(
        len(visits) == q["subscriptions"]["denominator"]
        and sum(bool(v["snapshot_seq"]) for v in visits) == len(confirmations),
        "visit accounting",
    )
    fields = "planned requested confirmed A B C A_runs B_runs C_runs A_ns B_ns".split()
    csvout(
        out / "tokens.csv",
        [
            dict(token=t, condition=identity.get(t), **{k: s[k] for k in fields})
            for t, s in sorted(tokens.items())
        ],
    )
    csvout(out / "subscriptions.csv", visits)
    csvout(out / "retirements.csv", retirements)
    csvout(out / "rest.csv", rest)
    atomic(out / "controls.json", ctrls)
    from urllib.parse import urlsplit, parse_qs

    depth = []
    for row in rest:
        url = urlsplit(row["url"])
        if url.path != "/book":
            continue
        token = parse_qs(url.query)["token_id"][0]
        match = checks.get(row["response_seq"], {})
        if match:
            require(match["token"] == token, "depth identity")
        depth.append(
            dict(
                token=token,
                request=row["seq"],
                response=row["response_seq"],
                http=row["status"],
                status=match.get(
                    "status", "UNALIGNED" if row["response_seq"] else "INCOMPLETE"
                ),
                ws=match.get("book_record_seq"),
                strict=False,
            )
        )
    require(
        sum(x["status"] == "MATCHED_POINT_UNPROVEN_CONTINUITY" for x in depth)
        == q["full_depth"]["numerator"],
        "depth check",
    )
    csvout(out / "depth.csv", depth)
    cutovers = []
    for record in ctrls:
        if record["kind"] != "rotation_decision":
            continue
        b = record["body"]
        target = set(b["new"])
        gone = set(b["old"]) - target
        ref = b["confirmation"]
        edge = min(traffic.known[identity[t]]["close_ns"] for t in gone)
        anchor = next(
            x["seq"]
            for x in reversed(ctrls)
            if x["seq"] < record["seq"]
            and x["kind"] == "rotation_begin"
            and x["body"]["plan"] == b["plan"]
        )
        proofs = {}
        if ref:
            for v in visits:
                if (
                    v["conn"] == ref["connection"]
                    and v["token"] in target
                    and v["request_seq"] <= ref["seq"]
                ):
                    proofs[v["token"]] = v
            require(
                set(proofs) == target
                and all(
                    v["snapshot_seq"] and v["snapshot_seq"] <= ref["seq"]
                    for v in proofs.values()
                ),
                "missing cutover snapshot",
            )
        done = max((v["snapshot_utc"] for v in proofs.values()), default=None)
        exits = [
            v for v in retirements if v["attempt_seq"] > anchor and v["token"] in gone
        ]
        cutovers.append(
            dict(
                plan=b["plan"],
                begin_seq=anchor,
                decision_seq=record["seq"],
                target=sorted(target),
                entering=sorted(target - set(b["old"])),
                retiring=sorted(gone),
                boundary_utc=edge,
                snapshots=proofs,
                confirmed_utc=done,
                gap_ns=max(0, done - edge) if done else None,
                gap_grade="C",
                handover_is_continuity_proof=False,
                old_unsubscribe=exits,
                server_ack=None,
            )
        )
    atomic(out / "rotation.json", cutovers)
    markets = traffic.report()
    for m in markets:
        if m["condition"] in traffic.known and not all(
            tokens[t]["confirmed"] for t in traffic.known[m["condition"]]["outcomes"]
        ):
            m["activity"] = "unconfirmed"
    require(sum(m["ws_bytes"] for m in markets) == total, "allocation")
    csvout(out / "markets.csv", markets)
    result = dict(
        records=count,
        segments=a["manifest_committed"],
        unresolved=a["unresolved_unindexed_artifacts"],
        ws_bytes=total,
        planned=sum(x["planned"] for x in tokens.values()),
        unique_confirmed=sum(bool(x["confirmed"]) for x in tokens.values()),
        unsubscriptions=len(retirements),
        written=sum(bool(r["written_seq"]) for r in retirements),
        post_write_events=sum(r["post_write_events"] for r in retirements),
        server_unsub_ack=None,
        grades={g: grades.get("polymarket." + g, 0) for g in "ABC"},
        intervals={g: sum(r["grade"] == g for r in runs) for g in "ABC"},
        controls=dict(collections.Counter(x["kind"] for x in ctrls)),
    )
    atomic(out / "summary.json", result)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for k in ("raw", "derived", "output"):
        p.add_argument(k, type=Path)
    a = p.parse_args()
    print(build(a.raw, a.derived, a.output))
