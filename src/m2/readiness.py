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


QUALITY_ALERTS = frozenset(
    {
        "C events observed",
        "quote_checks below minimum",
        "strict_events below minimum",
        "quote_checks no evidence",
        "strict_events no evidence",
        "no aligned full depth",
        "full depth mismatch",
        "polluted or resync pending",
        "snapshot pending",
        "planned tokens without confirmed snapshots",
        # Markets in the plan pass their close time routinely during a long
        # recording; rotation retires them. Their presence is a coverage /
        # data-quality signal, not a runtime fault, and must not stop the
        # recorder (2026-12-14 6h trial halted at 16 min on this alert).
        "expired market in last plan",
        # Handover rotation gap (new target snapshot unconfirmed before retiring
        # expired IDs) is a coverage/quality signal, not a fatal L0/L1 crash.
        "rotation gap: unconfirmed target before retiring expired IDs",
        # Non-core scout probe parse error does not affect core-16 recording
        # integrity; keep visible in raw & data_quality alerts.
        "invalid scout book",
        # Optional non-core catalog paging truncated while core-16 discovery
        # succeeded; existing plan is retained safely. Keep visible in raw &
        # data_quality alerts without killing core-16 engineering capture.
        "optional catalog paging incomplete, core plan retained",
    }
)


def classify_alert(
    alert,
    *,
    l0_phase=None,
    l0_failure=None,
    clean_stop=False,
    post_stop_synced=False,
):
    """Classify a single monitor alert without discarding or hiding it.

    Categories:
      - lifecycle: normal scheduled stopping/stopped transitions and post-stop
        plan teardown after L1 has caught up to L0.
      - data_quality: data-grade/completeness/reconciliation quality alerts.
      - operational_fault: true runtime/infrastructure/integrity failures.
    """
    if alert == "L0 stopping" and l0_phase == "stopping" and not l0_failure:
        return (
            "lifecycle",
            False,
            False,
            "Normal graceful shutdown drain phase (within 15s timeout, no failure)",
        )
    if (
        alert == "L0 stopped"
        and l0_phase == "stopped"
        and not l0_failure
        and clean_stop
        and post_stop_synced
    ):
        return (
            "lifecycle",
            False,
            False,
            "Normal terminal stopped state after verified clean shutdown and L1 sync",
        )
    if (
        alert == "planned tokens without confirmed snapshots"
        and l0_phase == "stopped"
        and not l0_failure
        and clean_stop
        and post_stop_synced
    ):
        return (
            "lifecycle",
            False,
            False,
            "Post-stop plan difference after L1 processed session exit and caught up to L0",
        )
    if alert in QUALITY_ALERTS or alert.startswith("invalid scout book "):
        return (
            "data_quality",
            False,
            True,
            "Observed data quality / reconciliation / grade alert during recording",
        )
    return (
        "operational_fault",
        True,
        True,
        "Operational/runtime/integrity fault affecting service health and admission",
    )


def evaluate_alert_semantics(logs, l0, *, clean_stop=False):
    """Classify all monitor alerts across a stopped run while preserving raw logs.

    Normal lifecycle events (graceful L0 stopping/stopped, post-stop plan
    teardown after L1 sync) do not falsely fail all_alerts_clear. Any true
    operational fault or active data-quality alert still fails the gate.
    """
    raw_counts = defaultdict(int)
    lifecycle = defaultdict(int)
    operational = defaultdict(int)
    data_quality = defaultdict(int)
    ledger_meta = {}
    l0_failure = (l0 or {}).get("failure")
    for sample in logs:
        phase = sample.get("l0_phase")
        l0_c = sample.get("l0_committed")
        l1_s = sample.get("l1_seq")
        synced = l0_c is not None and l1_s is not None and l1_s == l0_c
        for alert in sample.get("alerts", []):
            raw_counts[alert] += 1
            cat, aff_eng, aff_strict, why = classify_alert(
                alert,
                l0_phase=phase,
                l0_failure=l0_failure,
                clean_stop=clean_stop,
                post_stop_synced=synced,
            )
            if cat == "lifecycle":
                lifecycle[alert] += 1
            elif cat == "data_quality":
                data_quality[alert] += 1
            else:
                operational[alert] += 1
            key = (alert, cat)
            if key not in ledger_meta:
                ledger_meta[key] = dict(
                    alert=alert,
                    category=cat,
                    count=0,
                    affects_engineering=aff_eng,
                    affects_strict_research=aff_strict,
                    rationale=why,
                )
            ledger_meta[key]["count"] += 1
    op_clear = bool(logs) and not operational
    dq_clear = bool(logs) and not data_quality
    return dict(
        total_samples=len(logs),
        clean_stop_verified=bool(clean_stop),
        raw_alert_counts=dict(sorted(raw_counts.items())),
        lifecycle_alerts=dict(sorted(lifecycle.items())),
        operational_faults=dict(sorted(operational.items())),
        data_quality_alerts=dict(sorted(data_quality.items())),
        operational_alerts_clear=op_clear,
        data_quality_alerts_clear=dq_clear,
        all_alerts_clear=op_clear and dq_clear,
        alert_ledger=sorted(
            ledger_meta.values(), key=lambda x: (x["category"], x["alert"])
        ),
    )


def evaluate_source_integrity(audit, l0, summary, rest_checks=None):
    """Strictly separate local persistence integrity from upstream source integrity.

    Local persistence integrity NEVER proves upstream source completeness.
    """
    stats = (l0 or {}).get("stats", {})
    received = int(stats.get("received", 0) or 0)
    committed = int(stats.get("committed", 0) or 0)
    rejected = int(stats.get("rejected", 0) or 0)
    summary_records = int((summary or {}).get("records", 0) or 0)
    segments = int((summary or {}).get("segments", 0) or 0)
    unresolved = list((summary or {}).get("unresolved", []))
    audit_issues = list((audit or {}).get("issues", []))
    hc = (audit or {}).get("hash_checks", {})
    manifest_committed = int((audit or {}).get("manifest_committed", 0) or 0)
    sessions = list((audit or {}).get("sessions", []))

    local_ok = (
        received > 0
        and received == committed == summary_records
        and rejected == 0
        and not unresolved
        and not audit_issues
        and hc.get("matched") == segments == manifest_committed
        and hc.get("failed", 0) == 0
        and hc.get("unchecked", 0) == 0
        and bool(sessions)
        and all(s.get("state") == "CLOSED" for s in sessions)
    )

    upstream_proven = bool(sessions) and all(
        s.get("upstream_complete_proven") is True for s in sessions
    )
    disconnects = int((summary or {}).get("grades", {}).get("disconnects", 0) or 0)
    missing_evidence = []
    if not upstream_proven:
        missing_evidence.extend(
            [
                "Polymarket WS provides no monotonic global sequence ID or gap-free continuity proof",
                "Manifest sessions record upstream_complete_proven=false",
                "REST /book snapshots are point-in-time without an exchange-aligned WS sequence watermark",
            ]
        )
        if disconnects > 0:
            missing_evidence.append(
                f"{disconnects} WS disconnect(s) created unprovable upstream gap intervals"
            )

    return dict(
        LOCAL_DOES_NOT_PROVE_UPSTREAM=True,
        local_persistence_integrity=dict(
            passed=local_ok,
            status="PASSED" if local_ok else "FAILED",
            received=received,
            committed=committed,
            rejected=rejected,
            segments=segments,
            hash_checks=hc,
            issues=len(audit_issues),
            unresolved=len(unresolved),
        ),
        upstream_source_integrity=dict(
            passed=upstream_proven,
            status="PASSED" if upstream_proven else "BLOCKED",
            upstream_complete_proven=upstream_proven,
            disconnect_count=disconnects,
            rest_reconciliation=evaluate_full_depth(rest_checks),
            missing_evidence=missing_evidence,
        ),
        STRICT_SOURCE_INTEGRITY_PASSED=bool(local_ok and upstream_proven),
    )


def evaluate_core16_quality(selected, coverage_threshold=None):
    """Build a reproducible per-epoch and per-token core-16 coverage report.

    Does not invent an unapproved research threshold; marks THRESHOLD_UNDEFINED
    when coverage_threshold is None and keeps engineering core availability
    separate from strict research admission.
    """
    epochs_out = []
    for i, ep in enumerate(selected["epochs"]):
        planned_ns = ep["planned_ns"]
        b_ns = ep["B_ns"]
        a_ns = ep["A_ns"]
        epochs_out.append(
            dict(
                epoch_index=i,
                planned_s=planned_ns / 1e9,
                joint_B_s=b_ns / 1e9,
                joint_B_ratio=(b_ns / planned_ns) if planned_ns > 0 else 0.0,
                joint_A_s=a_ns / 1e9,
                longest_continuous_B_s=ep["longest_B_ns"] / 1e9,
                max_gap_s=ep["max_gap_ns"] / 1e9,
                split_s=ep["split_ns"] / 1e9,
                rotation_wait_s=ep["rotation_wait_ns"] / 1e9,
                rotation_only_s=ep["rotation_only_ns"] / 1e9,
                entering_count=len(ep["entering"]),
                token_B_s={t: v / 1e9 for t, v in ep["token_B_ns"].items()},
                top_loss_reasons_token_s=[
                    dict(reason=k, token_seconds=v / 1e9)
                    for k, v in sorted(
                        ep["lost_token_ns"].items(), key=lambda kv: -kv[1]
                    )
                ],
            )
        )
    total_planned = selected["planned_ns"]
    total_b = selected["B_ns"]
    total_ratio = (total_b / total_planned) if total_planned > 0 else 0.0
    eng_core = total_b > 0 and all(ep["B_ns"] > 0 for ep in selected["epochs"])
    if coverage_threshold is None:
        strict_passed = False
        thresh_status = "THRESHOLD_UNDEFINED"
    else:
        if not 0 < coverage_threshold <= 1:
            raise ValueError("invalid core16 coverage_threshold")
        strict_passed = all(
            ep["joint_B_ratio"] >= coverage_threshold for ep in epochs_out
        )
        thresh_status = "DEFINED"
    return dict(
        engineering_core_passed=eng_core,
        strict_research_coverage_passed=strict_passed,
        RESEARCH_COVERAGE_THRESHOLD_STATUS=thresh_status,
        threshold=coverage_threshold,
        total_planned_s=total_planned / 1e9,
        total_joint_B_s=total_b / 1e9,
        total_joint_B_ratio=total_ratio,
        total_joint_A_s=selected["A_ns"] / 1e9,
        longest_continuous_B_s=selected["longest_B_ns"] / 1e9,
        epochs=epochs_out,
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
