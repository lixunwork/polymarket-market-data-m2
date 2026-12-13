"""Phase 11 6-hour per-minute monitor and independent hourly summary generator.

Preserves every raw per-minute JSONL sample without discarding logs, and emits
independent hourly statistics files (hourly_summary_H{n}.json + hourly_summary.json).
"""

import argparse
import json
import shutil
import signal
import time
from pathlib import Path

from m2.monitor import check as monitor_check
from m2.service import atomic


def _load_json(path: Path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


def sample_once(run_dir: Path, now_ns: int, prev: dict | None = None):
    """Capture one complete per-minute telemetry snapshot from a live/stopped run."""
    l0 = _load_json(run_dir / "l0.json")
    l1 = _load_json(run_dir / "derived" / "l1.json")
    health = monitor_check(run_dir, now_ns)
    stats = l0.get("stats", {})
    backlog = l1.get("backlog", {})
    grades = l1.get("grades", {})
    rest_checks = l1.get("rest_checks", {})
    snapshots = l1.get("snapshots", {})

    l0_recv = int(stats.get("received", 0) or 0)
    l0_comm = int(stats.get("committed", 0) or 0)
    l1_seq = int(l1.get("seq", 0) or 0)

    dt_s = (now_ns - prev["utc_ns"]) / 1e9 if prev and now_ns > prev["utc_ns"] else None
    l0_rps = round((l0_recv - prev["l0_received"]) / dt_s, 2) if dt_s else 0.0
    l1_rps = round((l1_seq - prev["l1_processed"]) / dt_s, 2) if dt_s else 0.0

    # Per-token snapshot confirmation state across active connections
    confirmed_tokens = sorted({t for toks in snapshots.values() for t in toks})
    rest_matched = int(rest_checks.get("numerator", 0) or 0)
    rest_den = int(rest_checks.get("denominator", 0) or 0)
    rest_fail = int(rest_checks.get("failed", 0) or 0)
    if "unchecked" in rest_checks and rest_checks["unchecked"] is not None:
        rest_unchecked = int(rest_checks["unchecked"])
    else:
        rest_unchecked = max(0, rest_den - rest_matched - rest_fail)
    rest_match_rate = round(rest_matched / rest_den, 6) if rest_den > 0 else None

    b_events = int(grades.get("polymarket.B", 0) or 0)
    c_events = int(grades.get("polymarket.C", 0) or 0)
    a_events = int(grades.get("polymarket.A", 0) or 0)

    usage = shutil.disk_usage(run_dir if run_dir.exists() else Path("/"))

    return dict(
        utc_ns=now_ns,
        session=l0.get("session"),
        l0_phase=l0.get("phase"),
        l0_received=l0_recv,
        l0_committed=l0_comm,
        l1_processed=l1_seq,
        queue_records=int(l0.get("queued", 0) or 0),
        queue_bytes=int(l0.get("queued_bytes", 0) or 0),
        queue_wait_max_ns=int(stats.get("queue_wait_max_ns", 0) or 0),
        l1_backlog_records=int(backlog.get("queued", 0) or 0),
        l1_backlog_bytes=int(backlog.get("queued_bytes", 0) or 0),
        l1_oldest_wait_ns=backlog.get("oldest_wait_ns"),
        l0_rps=l0_rps,
        l1_rps=l1_rps,
        l0_cpu_s=l0.get("cpu_s"),
        l0_peak_rss_kib=l0.get("peak_rss_kib"),
        l1_cpu_s=l1.get("cpu_s"),
        l1_peak_rss_kib=l1.get("peak_rss_kib"),
        disk_free_bytes=usage.free,
        wal_bytes=int(backlog.get("wal_bytes", 0) or 0),
        ws_connections=len(snapshots),
        ws_disconnects=int(grades.get("disconnects", 0) or 0),
        rest_checks_matched=rest_matched,
        rest_checks_failed=rest_fail,
        rest_checks_unchecked=rest_unchecked,
        rest_checks_total=rest_den,
        rest_match_rate=rest_match_rate,
        core16_confirmed_tokens=len(confirmed_tokens),
        core16_missing_snapshots=int(l1.get("missing_snapshots", 0) or 0),
        grade_counts=dict(A=a_events, B=b_events, C=c_events),
        alerts=health["alerts"],
        alert_classification=health["alert_classification"],
        operational_alerts=health["operational_alerts"],
        lifecycle_alerts=health["lifecycle_alerts"],
        data_quality_alerts=health["data_quality_alerts"],
        engineering_live_ok=health["engineering_live_ok"],
    )


def aggregate_hourly(samples: list[dict], *, bucket_seconds: int = 3600):
    """Group raw per-minute samples into independent hourly buckets."""
    if not samples:
        return []
    t0 = samples[0]["utc_ns"]
    buckets = {}
    for s in samples:
        idx = max(0, int((s["utc_ns"] - t0) // (bucket_seconds * 1_000_000_000)))
        buckets.setdefault(idx, []).append(s)

    out = []
    prev_end = None
    for idx in sorted(buckets):
        rows = buckets[idx]
        first = rows[0]
        last = rows[-1]
        base_recv = prev_end["l0_received"] if prev_end else 0
        base_comm = prev_end["l0_committed"] if prev_end else 0
        base_l1 = prev_end["l1_processed"] if prev_end else 0
        base_disc = prev_end["ws_disconnects"] if prev_end else 0
        out.append(
            dict(
                hour_index=idx + 1,
                start_utc_ns=first["utc_ns"],
                end_utc_ns=last["utc_ns"],
                samples=len(rows),
                l0_received_delta=max(0, last["l0_received"] - base_recv),
                l0_committed_delta=max(0, last["l0_committed"] - base_comm),
                l1_processed_delta=max(0, last["l1_processed"] - base_l1),
                ws_disconnects_delta=max(0, last["ws_disconnects"] - base_disc),
                avg_l0_rps=round(sum(r["l0_rps"] for r in rows) / len(rows), 2),
                avg_l1_rps=round(sum(r["l1_rps"] for r in rows) / len(rows), 2),
                max_queue_records=max(r["queue_records"] for r in rows),
                max_l1_backlog_records=max(r["l1_backlog_records"] for r in rows),
                min_disk_free_bytes=min(r["disk_free_bytes"] for r in rows),
                max_wal_bytes=max(r["wal_bytes"] for r in rows),
                max_l0_rss_kib=max((r["l0_peak_rss_kib"] or 0) for r in rows),
                max_l1_rss_kib=max((r["l1_peak_rss_kib"] or 0) for r in rows),
                operational_fault_samples=sum(1 for r in rows if r["operational_alerts"]),
                data_quality_alert_samples=sum(1 for r in rows if r["data_quality_alerts"]),
                engineering_live_ok_samples=sum(1 for r in rows if r["engineering_live_ok"]),
            )
        )
        prev_end = last
    return out


def run_monitor(run_dir: Path, out_dir: Path, *, interval_s: float = 60.0, max_samples: int | None = None):
    out_dir.mkdir(parents=True, exist_ok=True)
    log_path = out_dir / "minute_metrics.jsonl"
    samples = []
    prev = None
    stop_flag = {"set": False}

    def _on_stop(_signum, _frame):
        stop_flag["set"] = True

    prev_term = signal.getsignal(signal.SIGTERM)
    prev_int = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGTERM, _on_stop)
    signal.signal(signal.SIGINT, _on_stop)
    try:
        while max_samples is None or len(samples) < max_samples:
            now = time.time_ns()
            s = sample_once(run_dir, now, prev)
            samples.append(s)
            prev = s
            with open(log_path, "a") as fh:
                fh.write(json.dumps(s, separators=(",", ":")) + "\n")
            hourly = aggregate_hourly(samples)
            atomic(out_dir / "hourly_summary.json", hourly)
            for h in hourly:
                atomic(out_dir / f"hourly_summary_H{h['hour_index']}.json", h)
            if s.get("l0_phase") == "stopped" and s["l1_processed"] == s["l0_committed"]:
                break
            if stop_flag["set"]:
                break
            if max_samples is not None and len(samples) >= max_samples:
                break
            # Sleep in short slices so SIGTERM triggers a final stopped sample promptly
            end = time.monotonic() + interval_s
            while time.monotonic() < end and not stop_flag["set"]:
                time.sleep(min(0.25, max(0.0, end - time.monotonic())))
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)
    return samples


def main():
    a = argparse.ArgumentParser(description="Phase 11 6-hour per-minute & hourly monitor")
    a.add_argument("run_dir", type=Path)
    a.add_argument("out_dir", type=Path)
    a.add_argument("--interval", type=float, default=60.0)
    a.add_argument("--max-samples", type=int, default=None)
    args = a.parse_args()
    run_monitor(args.run_dir, args.out_dir, interval_s=args.interval, max_samples=args.max_samples)


if __name__ == "__main__":
    main()
