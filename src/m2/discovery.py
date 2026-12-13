"""Observation-only market selection. Group membership is for collection, never proof of payoff equivalence."""

import hashlib
import re
import statistics
from collections import deque
from datetime import datetime
from decimal import Decimal
from urllib.parse import urlencode
from .metadata import token_map
from .orderbook import levels
from .storage import canonical
from .universe import choose_plan

BASE = "https://gamma-api.polymarket.com/"
CLOB = "https://clob.polymarket.com/"
VERSIONS = {"version": ["v1", "v2"]}


def periods(now):
    return [
        f"{coin}-updown-{mins}m-{start}"
        for mins in (5, 15)
        for coin in ("btc", "eth")
        for start in ((now // (60 * mins) + i) * 60 * mins for i in (0, 1))
    ]


def core_url(now):
    return (
        BASE
        + "markets/keyset?"
        + urlencode(dict(slug=periods(now), **VERSIONS), doseq=True)
    )


def page_url(size, cursor=None):
    params = dict(
        closed="false", limit=size, order="volume24hr", ascending="false", **VERSIONS
    )
    if cursor:
        params["after_cursor"] = cursor
    return BASE + "events/keyset?" + urlencode(params, doseq=True)


def expiry(row):
    dt = datetime.fromisoformat(row["endDate"])
    if dt.tzinfo is None:
        raise ValueError("ambiguous expiry")
    return int(dt.timestamp() * 1e9)


class Scout:
    """Repeated public observations. Price changes and last trade changes are lower bounds."""

    def __init__(self):
        self.samples = {}

    def add(self, token, row, ns, fee):
        if row["asset_id"] != token:
            raise ValueError("token mismatch")
        bids, asks = levels(row["bids"]), levels(row["asks"])
        if not bids or not asks or max(bids) >= min(asks):
            return
        b, a = max(bids), min(asks)
        history = self.samples.setdefault(token, deque(maxlen=20))
        history.append(
            (
                ns,
                (a + b) / 2,
                a - b,
                min(b * bids[b], a * asks[a]),
                row.get("hash"),
                row.get("last_trade_price"),
                fee,
            )
        )

    def metrics(self, token, now):
        h = [
            s for s in self.samples.get(token, []) if 0 <= now - s[0] <= 120_000_000_000
        ]
        if len(h) < 3 or h[-1][6] is None:
            return {}
        seconds = Decimal(h[-1][0] - h[0][0]) / 10**9
        if seconds <= 0:
            return {}

        def rate(i):
            return str(
                sum(a[i] != b[i] and None not in (a[i], b[i]) for a, b in zip(h, h[1:]))
                / seconds
            )

        mid = [x[1] for x in h]
        return dict(
            observed_utc_ns=h[-1][0],
            updates_per_s=rate(4),
            price_moves_per_s=rate(1),
            price_amplitude=str(max(mid) - min(mid)),
            median_spread=str(statistics.median(x[2] for x in h)),
            best_depth_usd=str(min(x[3] for x in h)),
            trades_per_s=rate(5),
            fee_rate=str(h[-1][6]),
            method="sampled book hash, midpoint, YES top notional, last trade changes, raw base_fee",
        )

    def prune(self, keep):
        self.samples = {k: v for k, v in self.samples.items() if k in keep}


def catalog(core, events, now, cfg, scout, *, target_period=None):
    markets = {}
    groups = []
    scouts = []
    missing = set(periods(now // 10**9 if target_period is None else target_period))
    failures = []

    def add(m):
        cid = m["conditionId"]
        tm = token_map(m)
        if (
            not isinstance(m.get("slug"), str)
            or not cid
            or len(tm) != 2
            or len(set(tm.values())) != 2
        ):
            raise ValueError("non-binary")
        if (
            not m.get("active")
            or m.get("closed")
            or m.get("archived")
            or not m.get("enableOrderBook")
            or expiry(m) <= now
        ):
            raise ValueError("inactive")
        if cid in markets and token_map(markets[cid]["raw"]) != tm:
            raise ValueError("conflicting identity")
        markets[cid] = dict(
            raw=m,
            metadata_version=hashlib.sha256(canonical(m)).hexdigest(),
            observed_utc_ns=now,
            close_utc_ns=expiry(m),
            active=True,
            metrics=scout.metrics(next(iter(tm)), now),
        )
        return cid

    def group(gid, ids, pool, ok=True):
        groups.append(
            dict(group_id=gid, conditions=ids, pool=pool, relationship_verified=ok)
        )

    for m in core:
        try:
            slug = m["slug"]
            if slug not in missing:
                continue
            cid = add(m)
            if set(token_map(m).values()) != {"Up", "Down"}:
                raise ValueError("unexpected core outcomes")
            group(slug, [cid], "A")
            missing.remove(slug)
        except (ValueError, KeyError, TypeError) as e:
            failures.append(str(e))
    for coin in ("btc", "eth"):
        for mins in (5, 15):
            ids = [
                c
                for c, v in markets.items()
                if v["raw"]["slug"].startswith(f"{coin}-updown-{mins}m-")
            ]
            if len(ids) == 2:
                group(f"{coin}-{mins}-roll", ids, "A")
    controls = 0
    for e in events:
        tags = {str(t.get("label", "")).lower() for t in e.get("tags", [])}
        related = re.search(r"\b(btc|eth|bitcoin|ethereum)\b", e.get("title", ""), re.I)
        control = tags.intersection(
            {"sports", "politics", "elections", "soccer", "basketball"}
        )
        active = [
            m for m in e.get("markets", []) if not m.get("closed") and m.get("active")
        ]
        ids = []
        for m in active:
            try:
                if m.get("slug") in periods(now // 10**9):
                    continue
                cid = add(m)
                if related:
                    ids.append(cid)
                    continue
                if (
                    float(m.get("liquidityNum") or 0) < 1000
                    or float(m.get("volume24hr") or 0) < 1000
                ):
                    continue
                if control and controls < cfg["max_controls"]:
                    group("control-" + cid, [cid], "D")
                    controls += 1
                elif (
                    not control
                    and float(m.get("spread", 1)) <= 0.02
                    and len(scouts) < cfg["scout_count"]
                ):
                    scouts.append(next(iter(token_map(m))))
                    group("scout-" + cid, [cid], "C")
            except (KeyError, ValueError, TypeError) as err:
                failures.append(str(err))
        if ids:
            group(
                "event-" + str(e["id"]),
                ids,
                "B",
                len(ids) == len(active)
                and all(
                    str(e["id"])
                    in {str(v.get("id")) for v in markets[c]["raw"].get("events", [])}
                    or not markets[c]["raw"].get("events")
                    for c in ids
                ),
            )
    plan = choose_plan(
        markets,
        groups,
        now,
        condition_cap=cfg["condition_cap"],
        token_cap=cfg["token_cap"],
        max_connections=cfg["max_connections"],
    )
    if cfg.get("separate_core") and len(plan["connections"]) < cfg["max_connections"]:
        # Split only already-selected whole groups. Preserve all chosen IDs.
        for i, shard in enumerate(plan["connections"]):
            groups = [
                g
                for g in plan["selected_groups"]
                if set(g["conditions"]) <= set(shard["conditions"])
            ]
            core_groups = [g for g in groups if g["pool"] == "A"]
            rest = [g for g in groups if g["pool"] != "A"]
            if not core_groups or not rest:
                continue

            def lane(gs, index):
                return dict(
                    shard=index,
                    tokens=[t for g in gs for t in g["tokens"]],
                    conditions=[c for g in gs for c in g["conditions"]],
                    groups=[gid for g in gs for gid in g["group_ids"]],
                )

            plan["connections"][i] = lane(core_groups, i)
            plan["connections"].append(lane(rest, len(plan["connections"])))
            plan.pop("plan_id")
            plan["plan_id"] = hashlib.sha256(canonical(plan)).hexdigest()
            break
    members = {}
    for g in plan["selected_groups"]:
        for cid in g["conditions"]:
            m = markets[cid]
            members[cid] = dict(
                outcomes=token_map(m["raw"]),
                slug=m["raw"]["slug"],
                pool=g["pool"],
                close_ns=m["close_utc_ns"],
                groups=g["group_ids"],
                version=m["metadata_version"],
            )
    return dict(
        plan=plan,
        members=members,
        scouts=scouts,
        missing_core=sorted(missing),
        rejection_examples=failures[:12],
        unspecified_universe=True,
    )


def transitions(before, after, now):
    for cid, m in before.items():
        if cid not in after:
            yield dict(
                action="exit",
                cid=cid,
                reason="expired" if m["close_ns"] <= now else "no longer selected",
                market=m,
            )
        elif m["outcomes"] != after[cid]["outcomes"]:
            raise ValueError("fixed tokens changed")
    for cid, m in after.items():
        if cid not in before:
            yield dict(
                action="join", cid=cid, reason="selected pool " + m["pool"], market=m
            )


def roll_core(previous, fresh, cfg, now):
    """Use only a complete current A ladder. Preserve entire older side shards verbatim."""
    core = fresh["members"]
    if (
        fresh["missing_core"]
        or len(core) != 8
        or {m["slug"] for m in core.values()} != set(periods(now // 10**9))
        or any(m["pool"] != "A" or m["close_ns"] <= now for m in core.values())
    ):
        return None
    plan = dict(fresh["plan"])
    old = previous["members"] if previous else {}
    keep = {c: m for c, m in old.items() if m["pool"] != "A"}
    if old and (set(core) == set(old) - set(keep) or set(core).intersection(keep)):
        return None
    if keep:
        past = previous["plan"]
        side = [s for s in past["connections"] if set(s["conditions"]) <= keep.keys()]
        if set().union(*(set(s["conditions"]) for s in side)) != set(keep):
            return None
        shards = plan["connections"] + side
        if (
            len(shards) > cfg["max_connections"]
            or len(core) + len(keep) > cfg["condition_cap"]
        ):
            return None
        plan.update(
            connections=[dict(s, shard=i) for i, s in enumerate(shards)],
            selected_conditions=len(core) + len(keep),
            selected_groups=plan["selected_groups"]
            + [g for g in past["selected_groups"] if g["pool"] != "A"],
            retained_from=past["plan_id"],
            retained_observed_ns=past.get(
                "retained_observed_ns", past["observed_utc_ns"]
            ),
        )
        plan.pop("plan_id")
        plan["plan_id"] = hashlib.sha256(canonical(plan)).hexdigest()
    return dict(
        fresh,
        members={**core, **keep},
        plan=plan,
        scouts=previous["scouts"] if previous else [],
        more_pages=True,
        fetch_complete_within_limit=False,
        phase="core_roll" if old else "early_core",
    )
