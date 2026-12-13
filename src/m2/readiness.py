"""Retrospective gates for isolated runs. No authority to start any service."""

from collections import defaultdict
import math

GiB = 1024**3


def coverage(groups):
    """Re-sweep subscription boundaries for pairs even when an unrelated leg is missing."""
    epochs = []
    for i, g in enumerate(groups):
        legs = g["tokens"]
        pairs = defaultdict(list)
        times = defaultdict(int)
        for token, v in legs.items():
            pairs[v["slug"]].append(token)
        if len(pairs) != 8 or any(len(ts) != 2 for ts in pairs.values()):
            raise ValueError("core group size")
        entering = set(legs) - set(groups[i - 1]["tokens"]) if i else set()
        boundaries = {g["start_ns"], g["end_ns"]}
        for v in legs.values():
            for s in v["subscriptions"]:
                boundaries.update([s["request_mono"], s["stop"]])
        cuts = sorted(boundaries)
        loss = sole = 0
        for row in g["timeline"]:
            a, b = row["start"], row["end"]
            missing = row["loss"]
            # Conservative direct attribution only to new target subscription waits.
            direct = {
                t
                for t in entering
                if missing.get(t)
                in ("rotation_pending", "snapshot_delay", "unconfirmed")
                and not any(
                    s["snapshot_mono"] and s["snapshot_mono"] <= a
                    for s in legs[t]["subscriptions"]
                )
            }
            if direct:
                loss += b - a
                if direct == set(missing):
                    sole += b - a
            edges = [a] + [x for x in cuts if a < x < b] + [b]
            for x, y in zip(edges, edges[1:]):

                def active(t):
                    return [
                        s["conn"]
                        for s in legs[t]["subscriptions"]
                        if s["request_mono"] <= x < s["stop"]
                    ]

                for slug, (u, v) in pairs.items():
                    if (
                        u not in missing
                        and v not in missing
                        and len(active(u)) == 1
                        and active(u) == active(v)
                    ):
                        times[slug] += y - x
        epochs.append(
            dict(
                start=g["start_ns"],
                planned_ns=g["planned_ns"],
                B_ns=g["joint_B_ns"],
                A_ns=g["joint_A_ns"],
                max_gap_ns=g["max_gap_ns"],
                split_ns=g["split_ns"],
                longest_B_ns=max(
                    (w["end"] - w["start"] for w in g["timeline"] if not w["missing"]),
                    default=0,
                ),
                token_B_ns={t: v["observed_B_ns"] for t, v in legs.items()},
                pair_same_conn_B_ns={s: times[s] for s in pairs},
                lost_token_ns=g["lost_token_ns"],
                entering=sorted(entering),
                rotation_wait_ns=loss,
                rotation_only_ns=sole,
            )
        )
    total = sum(x["planned_ns"] for x in epochs)
    if total <= 0:
        raise ValueError("no core plan")
    return dict(
        epochs=epochs,
        planned_ns=total,
        B_ns=sum(x["B_ns"] for x in epochs),
        A_ns=sum(x["A_ns"] for x in epochs),
        pair_plan_ns=8 * total,
        pair_B_ns=sum(sum(x["pair_same_conn_B_ns"].values()) for x in epochs),
        longest_B_ns=max(x["longest_B_ns"] for x in epochs),
    )


def budget(observed, peak_wal, other=0):
    sizes = observed["observed_allocated"]
    reserve = max(30 * GiB, observed["reserve"])
    free = observed["free_at_report"]
    rate = (sizes["L0"] + sizes["L1"] + other) / observed["measured_seconds"]

    def horizon(h):
        growth = math.ceil(h * 3600 * rate)
        need = growth + peak_wal + reserve
        return dict(growth=growth, required=need, shortfall=max(0, need - free))

    return dict(
        allocated=sizes,
        other=other,
        reserve=reserve,
        free=free,
        wal_margin=peak_wal,
        daily=rate * 86400,
        six_hours=horizon(6),
        days14=horizon(336),
        days30=horizon(720),
    )


def evaluate_full_depth(rest_checks, coverage_threshold=None):
    """Evaluate full-depth REST reconciliation without shrinking the denominator.

    Distinguishes having any aligned match from passing a full-depth coverage
    gate. When no approved numerical coverage threshold is defined, fails
    closed with THRESHOLD_UNDEFINED and FULL_DEPTH_PASSED=False.
    """
    m = rest_checks or {}
    matched = int(m.get("numerator", 0) or 0)
    denominator = int(m.get("denominator", 0) or 0)
    failed = int(m.get("failed", 0) or 0)
    if "unchecked" in m and m["unchecked"] is not None:
        unaligned = int(m["unchecked"])
    else:
        unaligned = max(0, denominator - matched - failed)
    if denominator < matched + failed + unaligned:
        denominator = matched + failed + unaligned
    ratio = matched / denominator if denominator > 0 else None
    any_aligned_match = matched > 0
    if failed > 0:
        status = "FULL_DEPTH_MISMATCH"
        passed = False
    elif denominator <= 0:
        status = "NO_DEPTH_SAMPLES"
        passed = False
    elif coverage_threshold is None:
        status = "THRESHOLD_UNDEFINED"
        passed = False
    else:
        if not 0 < coverage_threshold <= 1:
            raise ValueError("invalid full_depth coverage_threshold")
        passed = ratio is not None and ratio >= coverage_threshold
        status = "FULL_DEPTH_PASSED" if passed else "BELOW_COVERAGE_THRESHOLD"
    return dict(
        matched=matched,
        failed=failed,
        denominator=denominator,
        ANY_ALIGNED_DEPTH_MATCH=any_aligned_match,
        UNALIGNED_DEPTH_COUNT=unaligned,
        FULL_DEPTH_COVERAGE_RATIO=ratio,
        FULL_DEPTH_PASSED=passed,
        status=status,
        threshold=coverage_threshold,
        threshold_status=(
            "THRESHOLD_UNDEFINED" if coverage_threshold is None else "DEFINED"
        ),
    )


def decide(checks, strict):
    required = {
        "l0",
        "replay",
        "isolation",
        "drain",
        "monitor",
        "disk",
        "disk_stop",
        "stable_load",
        "core",
        "stop",
        "reconnect",
    }
    scientific = {
        "A_events",
        "A_joint",
        "quotes",
        "full_depth",
        "no_C",
        "source_integrity",
        "all_alerts_clear",
    }

    def failures(keys, proof):
        return sorted(k for k in keys | set(proof) if proof.get(k) is not True)

    issues = failures(required, checks)
    limits = failures(scientific, strict)
    return dict(
        ENGINEERING_TRIAL_READY=not issues,
        STRICT_RESEARCH_READY=not (issues or limits),
        engineering_blockers=issues,
        research_blockers=limits,
        checks=checks,
        strict_checks=strict,
        authorized=False,
        scope="stopped sample only, requires new preflight, ChatGPT review and Li approval",
    )
