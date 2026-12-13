"""Phase 11 independent post-run 6-hour quality & integrity auditor.

Produces all 12 required audit dimensions from a stopped run export and
already-computed or freshly replayed reports. Strictly preserves
STRICT_RESEARCH_READY = False unless all strict gates pass on real evidence.
"""

import argparse
import collections
import json
from contextlib import closing
from pathlib import Path

from m2.audit import audit as audit_raw
from m2.readiness import (
    evaluate_alert_semantics,
    evaluate_core16_quality,
    evaluate_full_depth,
    evaluate_source_integrity,
)
from m2.service import atomic
from m2.storage import manifest_read


def _hourly_from_manifest(raw_dir: Path):
    """Compute exact per-hour L0 persisted counts directly from committed segments."""
    hourly = collections.defaultdict(lambda: dict(segments=0, committed_records=0, size_bytes=0))
    with closing(manifest_read(raw_dir)) as db:
        sess = db.execute("select min(started_utc_ns) from sessions").fetchone()[0]
        if sess is None:
            return []
        for row in db.execute(
            "select count, size_bytes, utc_min_ns from segments where status='COMMITTED' order by rowid"
        ):
            ts = row["utc_min_ns"] or sess
            h = max(0, int((ts - sess) // 3_600_000_000_000)) + 1
            hourly[h]["segments"] += 1
            hourly[h]["committed_records"] += int(row["count"])
            hourly[h]["size_bytes"] += int(row["size_bytes"])
    return [dict(hour_index=h, **hourly[h]) for h in sorted(hourly)]


def audit_stopped_trial(export_dir: Path, report_dir: Path, out_dir: Path, *, full_verify: bool = True):
    out_dir.mkdir(parents=True, exist_ok=True)
    l0 = json.loads((export_dir / "l0.json").read_text())
    l1 = json.loads((export_dir / "online-l1.json").read_text())
    summary = json.loads((report_dir / "summary.json").read_text())
    assessment = json.loads((report_dir / "assessment.json").read_text())
    controls = json.loads((report_dir / "controls.json").read_text()) if (report_dir / "controls.json").exists() else {}

    raw_audit = audit_raw(export_dir / "raw", full_verify=full_verify)
    hourly_l0 = _hourly_from_manifest(export_dir / "raw")

    # Disconnect & recovery timeline from controls (list or dict with events)
    ctrl_events = controls if isinstance(controls, list) else controls.get("events", [])
    disconnect_timeline = [
        ev
        for ev in ctrl_events
        if isinstance(ev, dict)
        and ev.get("kind", ev.get("stream_type"))
        in ("connection_open", "disconnect", "rotation_begin", "rotation_decision")
    ]

    src_integrity = evaluate_source_integrity(raw_audit, l0, summary, l1.get("rest_checks"))
    core16 = evaluate_core16_quality(assessment["coverage"])
    full_depth = evaluate_full_depth(l1.get("rest_checks"))

    logs = assessment.get("health_samples", [])
    clean_stop = bool(assessment["gates"]["checks"].get("stop"))
    alert_sem = evaluate_alert_semantics(logs, l0, clean_stop=clean_stop)

    # Explicit separated integrity checks (never rely on assessment replay=true alone)
    l0_session = l0.get("session")
    l1_session = l1.get("session")
    l0_phase_stopped = l0.get("phase") == "stopped"
    l0_failure_empty = not l0.get("failure")

    manifest_sessions_all = list(raw_audit.get("sessions", []))
    matching_manifest_sessions = [
        s for s in manifest_sessions_all if s.get("session_id") == l0_session
    ]
    manifest_session_closed = (
        bool(l0_session)
        and bool(matching_manifest_sessions)
        and all(s.get("state") == "CLOSED" for s in matching_manifest_sessions)
        and all(s.get("state") == "CLOSED" for s in manifest_sessions_all)
        and raw_audit.get("active_sessions", 0) == 0
    )

    assessment_sessions = sorted(
        {
            s
            for s in (
                [assessment.get("session")]
                + [h.get("session") for h in logs if isinstance(h, dict)]
            )
            if s
        }
    )
    session_id_match = bool(l0_session) and l0_session == l1_session
    assessment_session_match = (
        bool(l0_session)
        and bool(assessment_sessions)
        and assessment_sessions == [l0_session]
    )

    l0_received_eq_committed = (
        l0["stats"]["received"] == l0["stats"]["committed"]
    )
    l0_committed_eq_l1_processed = l0["stats"]["committed"] == l1.get("seq")
    cursor_match = l0_received_eq_committed and l0_committed_eq_l1_processed
    queue_zero = (
        l0.get("queued", 0) == 0
        and l0.get("queued_bytes", 0) == 0
        and l1.get("backlog", {}).get("queued", 0) == 0
        and l1.get("backlog", {}).get("queued_bytes", 0) == 0
    )
    l0_l1_stop_consistency = dict(
        passed=(
            l0_phase_stopped
            and l0_failure_empty
            and session_id_match
            and manifest_session_closed
            and assessment_session_match
            and cursor_match
            and queue_zero
        ),
        l0_phase_stopped=l0_phase_stopped,
        l0_failure_empty=l0_failure_empty,
        session_id_match=session_id_match,
        manifest_session_closed=manifest_session_closed,
        assessment_session_match=assessment_session_match,
        assessment_sessions=assessment_sessions,
        l0_received_eq_committed=l0_received_eq_committed,
        l0_committed_eq_l1_processed=l0_committed_eq_l1_processed,
        cursor_match=cursor_match,
        queue_zero=queue_zero,
        l0_phase=l0.get("phase"),
        l0_failure=l0.get("failure"),
        l0_session=l0_session,
        l1_session=l1_session,
        l0_received=l0["stats"]["received"],
        l0_committed=l0["stats"]["committed"],
        l1_processed=l1.get("seq"),
        l0_queued=l0.get("queued", 0),
        l0_queued_bytes=l0.get("queued_bytes", 0),
        l1_queued=l1.get("backlog", {}).get("queued", 0),
        l1_queued_bytes=l1.get("backlog", {}).get("queued_bytes", 0),
    )

    hc = raw_audit["hash_checks"]
    cov = raw_audit.get("manifest_coverage_of_physical_final_files", {})
    seg_sha_passed = (
        not raw_audit["issues"]
        and not raw_audit.get("missing_committed_files")
        and not raw_audit.get("unresolved_unindexed_artifacts")
        and not raw_audit.get("duplicate_final_and_partial")
        and not raw_audit.get("quarantined_segments")
        and cov.get("unindexed_or_not_committed", 0) == 0
        and hc.get("failed", 0) == 0
        and hc.get("unchecked", 0) == 0
        and hc.get("matched", 0) == raw_audit["manifest_committed"]
    )
    local_persistence_passed = bool(src_integrity["local_persistence_integrity"]["passed"])
    replay_verified = bool(assessment["gates"]["checks"].get("replay")) and assessment_session_match

    audit_checks = dict(
        local_persistence_integrity_passed=local_persistence_passed,
        segment_sha256_integrity_passed=seg_sha_passed,
        online_offline_replay_verified=replay_verified,
        assessment_session_match=assessment_session_match,
        l0_phase_stopped=l0_phase_stopped,
        l0_failure_empty=l0_failure_empty,
        l0_l1_session_id_match=session_id_match,
        manifest_session_closed=manifest_session_closed,
        l0_received_eq_committed=l0_received_eq_committed,
        l0_committed_eq_l1_processed=l0_committed_eq_l1_processed,
        queues_and_bytes_zero=queue_zero,
    )
    audit_incomplete_reasons = sorted(k for k, v in audit_checks.items() if not v)
    audit_complete = not audit_incomplete_reasons
    audit_status = (
        "COMPLETE"
        if audit_complete
        else (
            "INCOMPLETE_L1_NOT_CAUGHT_UP"
            if not l0_committed_eq_l1_processed
            else "INCOMPLETE:" + ",".join(audit_incomplete_reasons)
        )
    )
    eng_ready = bool(assessment["gates"]["ENGINEERING_TRIAL_READY"]) and audit_complete

    # Strict research gate: independently constrained by all research gates
    # (never allow an old assessment green flag to override independent blockers).
    no_c_grade = int(summary.get("grades", {}).get("C", 0) or 0) == 0
    core16_threshold_defined = core16.get("RESEARCH_COVERAGE_THRESHOLD_STATUS") == "DEFINED"
    core16_passed = bool(core16_threshold_defined and core16.get("RESEARCH_COVERAGE_PASSED"))
    strict_checks = dict(
        audit_complete=audit_complete,
        assessment_strict_ready=bool(assessment["gates"].get("STRICT_RESEARCH_READY")),
        local_persistence_integrity=local_persistence_passed,
        upstream_source_integrity=bool(src_integrity["upstream_source_integrity"]["passed"]),
        full_depth_passed=bool(full_depth.get("FULL_DEPTH_PASSED")),
        alerts_clear=bool(alert_sem.get("all_alerts_clear")),
        data_quality_no_C=no_c_grade,
        core16_threshold_passed=core16_passed,
    )
    strict_ready = all(strict_checks.values())
    combined_blockers = sorted(
        set(assessment["gates"].get("research_blockers", []))
        | {f"independent:{k}" for k, v in strict_checks.items() if not v}
    )

    result = dict(
        session=l0_session,
        audit_complete=audit_complete,
        audit_status=audit_status,
        audit_checks=audit_checks,
        audit_incomplete_reasons=audit_incomplete_reasons,
        hourly_persistence=hourly_l0,
        totals=dict(
            l0_received=l0["stats"]["received"],
            l0_committed=l0["stats"]["committed"],
            l1_processed=l1["seq"],
            rejected=l0["stats"]["rejected"],
            queued_end=l0["queued"],
            queued_bytes_end=l0["queued_bytes"],
        ),
        core16_coverage=core16,
        grade_distribution=summary.get("grades", {}),
        disconnect_and_rotation_timeline=disconnect_timeline,
        segment_sha256_integrity=dict(passed=seg_sha_passed, hash_checks=hc, issues=len(raw_audit["issues"])),
        online_offline_replay_evidence=dict(verified=replay_verified, assessment_session_match=assessment_session_match),
        l0_l1_stop_consistency=l0_l1_stop_consistency,
        local_persistence_integrity=src_integrity["local_persistence_integrity"],
        upstream_source_integrity=src_integrity["upstream_source_integrity"],
        segment_sha256_verification=raw_audit["hash_checks"],
        full_depth_evaluation=full_depth,
        alert_semantics=alert_sem,
        offline_replay_verified=replay_verified,
        strict_research_checks=strict_checks,
        ENGINEERING_TRIAL_READY=eng_ready,
        STRICT_RESEARCH_READY=strict_ready,
        research_blockers=combined_blockers,
        authorized=False,
    )
    atomic(out_dir / "six_hour_audit.json", result)

    md = [
        "# Six-Hour Trial Independent Quality & Integrity Audit",
        "",
        f"- Session: `{result['session']}`",
        f"- `ENGINEERING_TRIAL_READY`: `{result['ENGINEERING_TRIAL_READY']}`",
        f"- `STRICT_RESEARCH_READY`: `{result['STRICT_RESEARCH_READY']}`",
        f"- Local Persistence Integrity: `{result['local_persistence_integrity']['status']}` "
        f"({result['segment_sha256_verification']['matched']}/{result['local_persistence_integrity']['segments']} segments SHA256 matched)",
        f"- Upstream Source Integrity: `{result['upstream_source_integrity']['status']}`",
        f"- Offline Replay Verified: `{result['offline_replay_verified']}`",
        f"- Core-16 Joint B Coverage: `{core16['total_joint_B_s']:.3f}s / {core16['total_planned_s']:.3f}s` "
        f"(`{100 * core16['total_joint_B_ratio']:.2f}%`), longest continuous `{core16['longest_continuous_B_s']:.3f}s`, "
        f"threshold status `{core16['RESEARCH_COVERAGE_THRESHOLD_STATUS']}`",
        "",
        "## Per-Hour L0 Persistence",
        "",
        "| Hour | Committed Segments | Committed Records | Size (Bytes) |",
        "|---:|---:|---:|---:|",
    ]
    for h in hourly_l0:
        md.append(
            f"| H{h['hour_index']} | {h['segments']} | {h['committed_records']} | {h['size_bytes']} |"
        )
    md.extend(
        [
            "",
            "## Per-Epoch Core-16 Joint B Coverage",
            "",
            "| Epoch | Planned (s) | Joint B (s) | Ratio | Longest Continuous (s) | Split (s) | Rot Wait (s) |",
            "|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for ep in core16["epochs"]:
        md.append(
            f"| {ep['epoch_index']} | {ep['planned_s']:.3f} | {ep['joint_B_s']:.3f} | "
            f"{100 * ep['joint_B_ratio']:.2f}% | {ep['longest_continuous_B_s']:.3f} | "
            f"{ep['split_s']:.3f} | {ep['rotation_wait_s']:.3f} |"
        )
    (out_dir / "SIX_HOUR_AUDIT_REPORT.md").write_text("\n".join(md) + "\n")
    return result


def main():
    a = argparse.ArgumentParser(description="Phase 11 independent 6-hour post-run audit")
    a.add_argument("export_dir", type=Path)
    a.add_argument("report_dir", type=Path)
    a.add_argument("out_dir", type=Path)
    a.add_argument("--no-full-verify", action="store_true")
    args = a.parse_args()
    res = audit_stopped_trial(
        args.export_dir, args.report_dir, args.out_dir, full_verify=not args.no_full_verify
    )
    print(
        json.dumps(
            dict(
                session=res["session"],
                ENGINEERING_TRIAL_READY=res["ENGINEERING_TRIAL_READY"],
                STRICT_RESEARCH_READY=res["STRICT_RESEARCH_READY"],
                local_persistence=res["local_persistence_integrity"]["status"],
                upstream_source=res["upstream_source_integrity"]["status"],
                segments_matched=res["segment_sha256_verification"]["matched"],
            )
        )
    )


if __name__ == "__main__":
    main()
