"""Independent heartbeat and storage watchdog for the two user services."""

import json
import time
import logging
import shutil
import sys
from pathlib import Path
from .service import log_to, atomic
from .readiness import classify_alert, decide, evaluate_full_depth


def release_status(checks, strict):
    """Post-stop evidence only. Operational health never substitutes for admission."""
    gates = decide(checks, strict)
    return dict(gates, strict_release=gates["STRICT_RESEARCH_READY"])


def check(root, now):
    alerts = []
    status = {}
    for key, path in [("l0", root / "l0.json"), ("l1", root / "derived/l1.json")]:
        try:
            state = json.loads(path.read_text())
            if not 0 <= now - state["utc_ns"] < 15e9:
                alerts.append(key + " heartbeat stale or clock jump")
            status[key] = state
        except (OSError, ValueError, KeyError, TypeError):
            alerts.append(key + " heartbeat missing or corrupt")
    a = status.get("l0", {})
    b = status.get("l1", {})
    if a:
        if a.get("phase") == "stopping" and not a.get("failure"):
            alerts.append("L0 stopping")
            start = a.get("stopping_since_ns")
            if type(start) != int or not 0 <= now - start < 15e9:
                alerts.append("shutdown stalled or clock jump")
        elif a.get("failure") or a.get("phase") != "running":
            alerts.append("L0 stopped")
        if a.get("blocked"):
            alerts.append("endpoint blocked")
        alerts.extend(a.get("alerts", []))
        if a.get("stats", {}).get("rejected"):
            alerts.append("ingress rejection")
        if (
            a.get("queued", 0) >= a.get("capacity", 4096) * 0.8
            or a.get("queued_bytes", 0) >= a.get("byte_capacity", 67108864) * 0.8
        ):
            alerts.append("queue >=80%")
        if a.get("expired"):
            alerts.append("expired market in last plan")
        if not a.get("selected"):
            alerts.append("empty market selection")
        if b and b.get("session") != a.get("session"):
            alerts.append("L1 session mismatch")
        if b and a.get("stats", {}).get("committed", 0) - b.get("seq", 0) > 20000:
            # Instantaneous backlog only. Burst ingress (e.g. 5-minute market
            # rollover snapshot flood) can spike this for seconds while L1 is
            # healthy and draining; the trial runner requires sustained lag
            # before stopping. Session mismatch above stays an instant fault.
            alerts.append("L1 lag")
    if b:
        try:
            if b.get("missing_snapshots") or a.get("planned_tokens") != b.get(
                "planned_tokens"
            ):
                alerts.append("planned tokens without confirmed snapshots")
            if b.get("pending_snapshots", 0):
                alerts.append("snapshot pending")
            if b.get("polluted", 0) or b.get("resync"):
                alerts.append("polluted or resync pending")
            for k, target in [("strict_events", 0.80), ("quote_checks", 0.999)]:
                m = b.get(k, {})
                if not m.get("denominator"):
                    alerts.append(k + " no evidence")
                elif m["numerator"] < target * m["denominator"]:
                    alerts.append(k + " below minimum")
            grade = b.get("grades", {})
            if grade.get("polymarket.C"):
                alerts.append("C events observed")
            if not b.get("rest_checks", {}).get("numerator"):
                alerts.append("no aligned full depth")
            if b.get("rest_checks", {}).get("failed", 0):
                alerts.append("full depth mismatch")
        except (TypeError, KeyError, AttributeError):
            alerts.append("quality metrics corrupt")
    if shutil.disk_usage(root).free < 36 * 1024**3:
        alerts.append("disk warning")
    # Classify every raw alert first without discarding or filtering alerts.
    # Only a verified clean stop with no failure and L1 caught up to L0 may
    # classify terminal stop events as lifecycle.
    synced_live = (
        a.get("stats", {}).get("committed") is not None
        and b.get("seq") is not None
        and b.get("seq") == a.get("stats", {}).get("committed")
    )
    clean_stop_live = (
        a.get("phase") == "stopped"
        and not a.get("failure")
        and synced_live
    )
    alert_classification = [
        dict(
            alert=al,
            category=cat,
            affects_engineering=aff_eng,
            affects_strict_research=aff_strict,
            rationale=why,
        )
        for al in alerts
        for cat, aff_eng, aff_strict, why in [
            classify_alert(
                al,
                l0_phase=a.get("phase"),
                l0_failure=a.get("failure"),
                clean_stop=clean_stop_live,
                post_stop_synced=synced_live,
            )
        ]
    ]
    lifecycle_alerts = [
        x["alert"] for x in alert_classification if x["category"] == "lifecycle"
    ]
    data_quality_alerts = [
        x["alert"] for x in alert_classification if x["category"] == "data_quality"
    ]
    operational = [
        x["alert"] for x in alert_classification if x["category"] == "operational_fault"
    ]
    if not a.get("session") or not b.get("session") or not b.get("seq"):
        operational.append("session or progress unverified")
        alert_classification.append(
            dict(
                alert="session or progress unverified",
                category="operational_fault",
                affects_engineering=True,
                affects_strict_research=True,
                rationale="Missing L0/L1 session identity or zero processed sequence",
            )
        )
    # All-run history, boot identities and capacity are unavailable live.
    # Do not let one green heartbeat imply research authorization.
    pending = release_status(
        {"monitor": not operational},
        {"all_alerts_clear": not operational and not data_quality_alerts},
    )
    return dict(
        utc_ns=now,
        alerts=alerts,
        alert_classification=alert_classification,
        ok=not alerts,
        strict_release=pending["strict_release"],
        ENGINEERING_TRIAL_READY=pending["ENGINEERING_TRIAL_READY"],
        STRICT_RESEARCH_READY=pending["STRICT_RESEARCH_READY"],
        evaluation="awaiting_stopped_audit",
        scope="heartbeat_only",
        operational_alerts=operational,
        lifecycle_alerts=lifecycle_alerts,
        data_quality_alerts=data_quality_alerts,
        data_alerts=data_quality_alerts,
        engineering_live_ok=not operational,
        l0_phase=a.get("phase"),
        session=a.get("session"),
        l0_committed=a.get("stats", {}).get("committed"),
        l1_seq=b.get("seq"),
        full_depth=evaluate_full_depth(b.get("rest_checks")),
        backlog=b.get("backlog", {}),
        recent_alerts=a.get("recent_alerts", []),
        release_evaluation="scripts/phase8_review.py after verified stop",
    )


def main():
    root = Path(sys.argv[1])
    log_to(root, "monitor")
    while True:
        report = check(root, time.time_ns())
        atomic(root / "health.json", report)
        logging.info("M2 HEALTH %s", json.dumps(report))
        if not report["ok"]:
            logging.error("M2 ALERT %s", report["alerts"])
        # Poll faster (2s) while operational alerts are present (e.g. startup
        # convergence or active faults) so health.json never stays stale for 10s.
        time.sleep(2 if report["operational_alerts"] else 10)


if __name__ == "__main__":
    main()
