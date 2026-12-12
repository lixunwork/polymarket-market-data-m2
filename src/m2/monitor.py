"""Independent heartbeat and storage watchdog for the two user services."""

import json
import time
import logging
import shutil
import sys
from pathlib import Path
from .service import log_to, atomic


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
        if a.get("failure") or a.get("phase") != "running":
            alerts.append("L0 stopped")
        if a.get("blocked"):
            alerts.append("endpoint blocked")
        alerts.extend(a.get("alerts", []))
        if a.get("stats", {}).get("rejected"):
            alerts.append("ingress rejection")
        if not a.get("selected"):
            alerts.append("empty market selection")
        if b and (
            b.get("session") != a.get("session")
            or a.get("stats", {}).get("committed", 0) - b.get("seq", 0) > 20000
        ):
            alerts.append("L1 lag or session mismatch")
    if shutil.disk_usage(root).free < 36 * 1024**3:
        alerts.append("disk warning")
    return dict(utc_ns=now, alerts=alerts, ok=not alerts)


def main():
    root = Path(sys.argv[1])
    log_to(root, "monitor")
    while True:
        report = check(root, time.time_ns())
        atomic(root / "health.json", report)
        if not report["ok"]:
            logging.error("M2 ALERT %s", report["alerts"])
        time.sleep(10)


if __name__ == "__main__":
    main()
