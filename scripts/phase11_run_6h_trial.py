"""Phase 11 supervised 6-hour engineering trial runner (FAIL-CLOSED by default).

Refuses to start unless ALL of the following hold:
  1. Independent read-only Preflight passes (PREFLIGHT_PASSED == True) with NO
     skipped network or git-clean checks.
  2. Explicit --expected-commit and --expected-tree match the checked-out repo.
  3. Explicit --li-approval-token is supplied. NOTE: --li-approval-token is a
     manual operator confirmation safeguard (NOT cryptographic identity
     authentication); external written approval from Li is still mandatory.

Hard-capped at 21,600 seconds (6 hours). Never permits 14-day collection.
Handles SIGTERM/SIGINT via a unified graceful shutdown path that stops L0 first,
waits for L1 catchup, allows final stopped telemetry sampling, cleans up every
child independently (with kill fallback on timeout), and writes a complete
trial_runner_summary.json.
"""

import argparse
import json
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from m2.readiness import GiB
from m2.service import atomic
import phase11_preflight

MAX_TRIAL_SECONDS = 21600  # 6 hours hard ceiling

# Only these three transient initialization alerts may be tolerated while
# progressing through MARKET_INITIALIZING / FEED_INITIALIZING / L1_INITIALIZING
# (bounded by independent per-stage timeouts). All raw alerts remain logged and
# recorded; real crashes, disk warnings, endpoint blocks, and queue faults
# ALWAYS trigger immediate controlled stop even during startup.
STARTUP_TRANSIENT_ALERTS = frozenset(
    {
        "empty market selection",
        "l1 heartbeat missing or corrupt",
        "session or progress unverified",
    }
)

# Self-recovering operational alerts that must persist continuously before
# stopping the trial; every other operational fault (including
# "L1 session mismatch") still stops immediately. Episodes remain visible in
# health/monitor logs and are counted in the trial summary.
# - "L1 lag": instantaneous backlog reading (committed - processed > 20000),
#   not proof L1 is stuck. 2026-12-14 rollover burst pushed lag to 26000 for
#   one health sample; L1 drained it in ~8s, yet the trial died at 810s.
#   Eighth trial same day: after 9852s RUNNING an ingress burst (~2460/s vs
#   L1 ~2150/s) held lag >20000 (peak 47338, oldest wait ~18s) past the old
#   60s grace and killed the trial, although L0 raw recording was unaffected
#   (queue highwater 3214/65536, rejected 0) and L1 drained the remaining
#   43053 records in ~16s after L0 stopped, ending L0 == L1 cleanly. A truly
#   stuck L1 still stops fast via heartbeat-stale / session-mismatch hard
#   faults, so lag alone gets 300s before it counts as sustained failure.
# - "incomplete discovery...": one discovery cycle fetched an incomplete
#   plan; the previous plan is retained by design and discovery retries
#   every ~12s, resolving on the next complete plan. 2026-12-14 restart
#   died at 20s RUNNING on this at a 5-minute boundary. Sustained presence
#   means the plan is genuinely stale and must stop.
GRACE_ALERT_SECONDS = {
    "L1 lag": 300.0,
    "queue >=80%": 30.0,
    "incomplete discovery, no silent removal of existing group": 180.0,
    "discovery incomplete": 180.0,
    "core shard missing, retaining previous plan": 180.0,
}
GRACE_ALERT_PREFIX_SECONDS = {
    "invalid REST JSON ": 180.0,
}
EXPIRED_MARKET_PREFIX = "expired_market:"
EXPIRED_MARKET_ESCALATION_SECONDS = 300.0
L1_LAG_ALERT = "L1 lag"
L1_LAG_GRACE_SECONDS = GRACE_ALERT_SECONDS[L1_LAG_ALERT]


def _grace_limit_for_alert(alert: str):
    if alert in GRACE_ALERT_SECONDS:
        return GRACE_ALERT_SECONDS[alert]
    for prefix, secs in GRACE_ALERT_PREFIX_SECONDS.items():
        if alert.startswith(prefix):
            return secs
    return None


def operational_stop_decision(
    op_alerts,
    *,
    stage,
    grace_since,
    now_mono,
    data_quality_alerts=(),
    expired_markets=(),
):
    """Return (stop_reason_or_None, new_grace_since_dict) for one health sample.

    - Hard operational faults stop IMMEDIATELY (zero grace).
    - Self-recovering transient operational alerts (GRACE_ALERT_SECONDS /
      GRACE_ALERT_PREFIX_SECONDS) must persist continuously for their configured
      window before stopping.
    - Expired markets are tracked PER MARKET ID ('expired_market:<cid>'):
      only if the SAME market ID remains unretired continuously for >= 300s
      does it escalate to 'operational_fault:expired_market_unretired_sustained:<cid>'.
      Retiring market A clears A's timer; a newly expired market B starts fresh
      at now_mono and NEVER inherits A's timer.
    """
    present_grace = {}
    hard_faults = []
    for al in op_alerts:
        limit = _grace_limit_for_alert(al)
        if limit is not None:
            present_grace[al] = grace_since.get(al, now_mono)
        elif stage == "RUNNING" or al not in STARTUP_TRANSIENT_ALERTS:
            hard_faults.append(al)

    if stage == "RUNNING":
        for item in expired_markets or ():
            cid = item.get("cid") if isinstance(item, dict) else str(item)
            if not cid:
                continue
            key = EXPIRED_MARKET_PREFIX + str(cid)
            present_grace[key] = grace_since.get(key, now_mono)

    if hard_faults:
        return "operational_fault:" + ",".join(hard_faults), present_grace

    for al, since in present_grace.items():
        if al.startswith(EXPIRED_MARKET_PREFIX):
            if now_mono - since >= EXPIRED_MARKET_ESCALATION_SECONDS:
                cid = al[len(EXPIRED_MARKET_PREFIX) :]
                return (
                    f"operational_fault:expired_market_unretired_sustained:{cid}",
                    present_grace,
                )
        else:
            limit = _grace_limit_for_alert(al)
            if limit is not None and now_mono - since >= limit:
                return "operational_fault:" + al, present_grace
    return None, present_grace


def validate_launch_gate(
    *,
    preflight_result: dict,
    li_approval_token: str | None,
    duration_seconds: int,
    expected_commit: str | None = None,
    expected_tree: str | None = None,
):
    """Fail-closed launch gate. Does not perform cryptographic identity auth."""
    reasons = []
    if not expected_commit or len(expected_commit.strip()) < 7:
        reasons.append("missing_expected_commit")
    if not expected_tree or len(expected_tree.strip()) < 7:
        reasons.append("missing_expected_tree")
    if not preflight_result.get("PREFLIGHT_PASSED"):
        reasons.append(
            "preflight_failed:" + ",".join(preflight_result.get("critical_failures", []))
        )
    if not li_approval_token or len(li_approval_token.strip()) < 8:
        reasons.append("missing_explicit_li_approval_token")
    if not 60 <= duration_seconds <= MAX_TRIAL_SECONDS:
        reasons.append(f"duration_out_of_bounds(60..{MAX_TRIAL_SECONDS})")
    return dict(
        allowed=not reasons,
        reasons=reasons,
        approval_token_note=(
            "Manual operator confirmation safeguard only (not identity authentication); "
            "external written Li approval is required."
        ),
    )


def _read_json(path: Path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


def _terminate_child(name: str, proc, timeout: float, cleanup_failures: list[str]):
    """Independently stop one child process with forced kill fallback on timeout."""
    if proc is None:
        return None
    if proc.poll() is not None:
        return proc.returncode
    try:
        proc.send_signal(signal.SIGTERM)
        return proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        cleanup_failures.append(f"{name}_sigterm_timeout_killed")
        try:
            proc.kill()
            return proc.wait(timeout=5)
        except Exception as exc:
            cleanup_failures.append(f"{name}_kill_failed:{exc}")
            return proc.poll()
    except Exception as exc:
        cleanup_failures.append(f"{name}_terminate_error:{exc}")
        return proc.poll()


def _feed_ready(l0_state: dict, l1_state: dict) -> bool:
    """Return True only when real WS feed frames or L1 WS/snapshot progress exist."""
    if int(l0_state.get("stats", {}).get("ws_messages", 0) or 0) > 0:
        return True
    if int(l1_state.get("strict_events", {}).get("denominator", 0) or 0) > 0:
        return True
    if any(l1_state.get("snapshots", {}).values()):
        return True
    grades = l1_state.get("grades", {})
    if any(int(grades.get(k, 0) or 0) > 0 for k in ("polymarket.A", "polymarket.B", "polymarket.C")):
        return True
    return False


def supervise_trial(
    run_dir: Path,
    *,
    duration_seconds: float,
    disk_warning_bytes: int,
    l0_cmd: list[str],
    l1_cmd: list[str],
    mon_cmd: list[str],
    p11_mon_cmd: list[str],
    l0_init_timeout: float = 15.0,
    market_init_timeout: float = 30.0,
    feed_init_timeout: float = 30.0,
    l1_init_timeout: float = 30.0,
    l0_stop_timeout: float = 30.0,
    l1_drain_timeout: float = 60.0,
    final_monitor_wait: float = 5.0,
    child_stop_timeout: float = 10.0,
    poll_interval: float = 2.0,
):
    """Run and supervise all 4 trial child processes with staged startup & unified shutdown."""
    sig_state = {"received": None}
    prev_term = signal.getsignal(signal.SIGTERM)
    prev_int = signal.getsignal(signal.SIGINT)

    def _on_signal(signum, _frame):
        if sig_state["received"] is None:
            sig_state["received"] = signal.Signals(signum).name

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    l0 = l1 = mon = p11_mon = None
    stop_reason = "scheduled_duration_reached"
    cleanup_failures: list[str] = []
    l0_final_committed = None
    l1_final_seq = None
    l1_drained = False
    queue_zero = False
    l0_exit = l1_exit = mon_exit = p11_mon_exit = None

    startup_t0_mono = time.monotonic()
    stage = "PROCESS_STARTING"
    stage_entered_mono = startup_t0_mono
    stage_entered_utc_ns = time.time_ns()
    startup_stages: list[dict] = [
        dict(stage=stage, entered_utc_ns=stage_entered_utc_ns, duration_s=None)
    ]
    startup_raw_alerts_observed: list[str] = []
    grace_since: dict = {}
    grace_episodes: dict = {}
    grace_max_sustained_seconds: dict = {}
    running_entered_mono = None
    running_started_at = None
    running_ended_mono = None
    deadline = None

    def _enter_stage(new_stage: str):
        nonlocal stage, stage_entered_mono, stage_entered_utc_ns
        nonlocal running_entered_mono, running_started_at, deadline
        now_m = time.monotonic()
        now_u = time.time_ns()
        startup_stages[-1]["duration_s"] = round(now_m - stage_entered_mono, 3)
        stage = new_stage
        stage_entered_mono = now_m
        stage_entered_utc_ns = now_u
        startup_stages.append(
            dict(stage=stage, entered_utc_ns=stage_entered_utc_ns, duration_s=None)
        )
        if new_stage == "RUNNING":
            running_entered_mono = now_m
            running_started_at = now_u
            deadline = now_m + duration_seconds

    try:
        l0 = subprocess.Popen(l0_cmd)
        # Stage 1: PROCESS_STARTING — wait for L0 to emit initial valid l0.json
        while True:
            if sig_state["received"]:
                stop_reason = f"operator_signal_{sig_state['received']}"
                break
            if l0.poll() is not None:
                stop_reason = f"l0_init_failed_rc_{l0.returncode}"
                break
            if time.monotonic() - stage_entered_mono > l0_init_timeout:
                stop_reason = "startup_timeout_PROCESS_STARTING"
                break
            l0_init = _read_json(run_dir / "l0.json")
            if l0_init.get("session") and l0_init.get("phase") == "running":
                break
            if l0_init.get("failure"):
                stop_reason = f"l0_init_failure:{l0_init['failure']}"
                break
            time.sleep(0.05)

        if stop_reason == "scheduled_duration_reached":
            l1 = subprocess.Popen(l1_cmd)
            mon = subprocess.Popen(mon_cmd)
            p11_mon = subprocess.Popen(p11_mon_cmd)
            _enter_stage("MARKET_INITIALIZING")

            # Deadline is created ONLY upon entering RUNNING so initialization
            # time is never subtracted from the configured 6-hour run duration.
            while deadline is None or time.monotonic() < deadline:
                if sig_state["received"]:
                    stop_reason = f"operator_signal_{sig_state['received']}"
                    break
                # Process crashes & disk hard warning ALWAYS stop immediately in every stage!
                if l0.poll() is not None:
                    stop_reason = f"l0_exited_early_rc_{l0.returncode}"
                    break
                if l1.poll() is not None:
                    stop_reason = f"l1_exited_early_rc_{l1.returncode}"
                    break
                if mon.poll() is not None:
                    stop_reason = f"m2_monitor_exited_early_rc_{mon.returncode}"
                    break
                if p11_mon.poll() is not None:
                    stop_reason = f"phase11_monitor_exited_early_rc_{p11_mon.returncode}"
                    break
                if shutil.disk_usage(run_dir).free < disk_warning_bytes:
                    stop_reason = "disk_warning_threshold_36gib_reached"
                    break

                l0_state = _read_json(run_dir / "l0.json")
                l1_state = _read_json(run_dir / "derived" / "l1.json")
                health = _read_json(run_dir / "health.json")
                op_alerts = list(health.get("operational_alerts") or [])

                # L0 terminal failure always stops immediately even during startup
                if l0_state.get("failure"):
                    stop_reason = f"l0_failure:{l0_state['failure']}"
                    break

                # Operational faults stop immediately, except grace alerts
                # which must persist continuously (see helper above).
                dq_alerts = list(health.get("data_quality_alerts") or [])
                expired_markets = list(l0_state.get("expired_markets") or [])
                now_mono = time.monotonic()
                prev_grace = grace_since
                fault_stop, grace_since = operational_stop_decision(
                    op_alerts,
                    stage=stage,
                    grace_since=grace_since,
                    now_mono=now_mono,
                    data_quality_alerts=dq_alerts,
                    expired_markets=expired_markets,
                )
                for al, since in grace_since.items():
                    if al not in prev_grace:
                        grace_episodes[al] = grace_episodes.get(al, 0) + 1
                    grace_max_sustained_seconds[al] = max(
                        grace_max_sustained_seconds.get(al, 0.0), now_mono - since
                    )
                if fault_stop:
                    stop_reason = fault_stop
                    break

                # Preserve all raw alerts observed during startup without discarding
                if stage != "RUNNING":
                    for al in health.get("alerts") or []:
                        if al not in startup_raw_alerts_observed:
                            startup_raw_alerts_observed.append(al)
                    for al in op_alerts:
                        if al not in startup_raw_alerts_observed:
                            startup_raw_alerts_observed.append(al)

                    # Advance through initialization stages sequentially (fail-closed on timeout)
                    if stage == "MARKET_INITIALIZING":
                        if (
                            int(l0_state.get("selected", 0) or 0) > 0
                            and int(l0_state.get("planned_tokens", 0) or 0) > 0
                        ):
                            _enter_stage("FEED_INITIALIZING")
                        elif time.monotonic() - stage_entered_mono > market_init_timeout:
                            stop_reason = "startup_timeout_MARKET_INITIALIZING"
                            break

                    if stage == "FEED_INITIALIZING":
                        if _feed_ready(l0_state, l1_state):
                            _enter_stage("L1_INITIALIZING")
                        elif time.monotonic() - stage_entered_mono > feed_init_timeout:
                            stop_reason = "startup_timeout_FEED_INITIALIZING"
                            break

                    if stage == "L1_INITIALIZING":
                        l1_ready = (
                            bool(l1_state)
                            and l1_state.get("session") == l0_state.get("session")
                            and int(l1_state.get("seq", 0) or 0) > 0
                        )
                        # Strictly require parseable health.json with a valid int
                        # utc_ns >= L1_INITIALIZING entry time and empty operational_alerts.
                        health_utc = health.get("utc_ns")
                        health_fresh = (
                            bool(health)
                            and type(health_utc) is int
                            and health_utc >= stage_entered_utc_ns
                        )
                        if l1_ready and health_fresh and not op_alerts:
                            _enter_stage("RUNNING")
                        elif time.monotonic() - stage_entered_mono > l1_init_timeout:
                            stop_reason = "startup_timeout_L1_INITIALIZING"
                            break
                # RUNNING: operational faults already enforced above
                # (instant, except sustained-lag grace).

                sleep_s = min(poll_interval, 0.25) if stage != "RUNNING" else poll_interval
                time.sleep(sleep_s)
    finally:
        if running_entered_mono is not None:
            running_ended_mono = time.monotonic()
        if startup_stages and startup_stages[-1]["duration_s"] is None:
            startup_stages[-1]["duration_s"] = round(
                time.monotonic() - stage_entered_mono, 3
            )
        # 1. Stop L0 first (stop accepting new WS work & drain REST)
        l0_exit = _terminate_child("l0", l0, l0_stop_timeout, cleanup_failures)

        # 2. Read final L0 state & committed sequence
        l0_final = _read_json(run_dir / "l0.json")
        if l0_final:
            l0_final_committed = l0_final.get("stats", {}).get("committed")

        # 3. Wait for L1 to drain up to final L0 committed sequence
        if l1 is not None and l0_final_committed is not None:
            drain_deadline = time.monotonic() + l1_drain_timeout
            while time.monotonic() < drain_deadline:
                l1_state = _read_json(run_dir / "derived" / "l1.json")
                if l1_state.get("seq") is not None:
                    l1_final_seq = l1_state["seq"]
                    if l1_final_seq >= l0_final_committed:
                        break
                if l1.poll() is not None:
                    break
                time.sleep(0.1)
            l1_state = _read_json(run_dir / "derived" / "l1.json")
            l1_final_seq = l1_state.get("seq", l1_final_seq)
            l1_drained = (
                l1_final_seq is not None and l1_final_seq == l0_final_committed
            )
            if not l1_drained:
                cleanup_failures.append(
                    f"l1_drain_incomplete(l1={l1_final_seq},l0={l0_final_committed})"
                )
            queue_zero = (
                l0_final.get("queued", 0) == 0
                and l0_final.get("queued_bytes", 0) == 0
                and l1_state.get("backlog", {}).get("queued", 0) == 0
                and l1_state.get("backlog", {}).get("queued_bytes", 0) == 0
            )
            if not queue_zero:
                cleanup_failures.append("queue_not_zero_after_stop")

        # 4. Allow phase11_monitor to capture final stopped sample before stopping it
        if p11_mon is not None and p11_mon.poll() is None:
            try:
                p11_mon.wait(timeout=final_monitor_wait)
            except subprocess.TimeoutExpired:
                pass

        # 5. Independently stop every remaining child (never skip cleanup on one timeout)
        l1_exit = _terminate_child("l1", l1, child_stop_timeout, cleanup_failures)
        p11_mon_exit = _terminate_child(
            "phase11_monitor", p11_mon, child_stop_timeout, cleanup_failures
        )
        mon_exit = _terminate_child(
            "m2_monitor", mon, child_stop_timeout, cleanup_failures
        )

        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)

    all_children_exited = all(
        p is None or p.poll() is not None for p in (l0, l1, mon, p11_mon)
    )
    cleanup_success = not cleanup_failures and all_children_exited
    reached_running = running_entered_mono is not None
    total_startup_wait_s = round(
        (running_entered_mono - startup_t0_mono)
        if reached_running
        else (time.monotonic() - startup_t0_mono),
        3,
    )
    running_duration_seconds = (
        round((running_ended_mono or time.monotonic()) - running_entered_mono, 3)
        if reached_running
        else 0.0
    )
    trial_completed = (
        stop_reason == "scheduled_duration_reached"
        and reached_running
        and running_duration_seconds >= duration_seconds
    )
    trial_success = (
        trial_completed
        and cleanup_success
        and l0_exit == 0
        and l1_drained
        and queue_zero
    )
    exit_code = exit_code_for_summary(
        dict(
            stop_reason=stop_reason,
            cleanup_success=cleanup_success,
            trial_completed=trial_completed,
            trial_success=trial_success,
        )
    )
    summary = dict(
        stop_reason=stop_reason,
        final_stage=stage,
        reached_running=reached_running,
        total_startup_wait_s=total_startup_wait_s,
        running_started_at=running_started_at,
        running_duration_seconds=running_duration_seconds,
        configured_duration_seconds=duration_seconds,
        startup_stages=startup_stages,
        startup_raw_alerts_observed=startup_raw_alerts_observed,
        l1_lag_episodes=grace_episodes.get(L1_LAG_ALERT, 0),
        l1_lag_max_sustained_seconds=round(
            grace_max_sustained_seconds.get(L1_LAG_ALERT, 0.0), 3
        ),
        l1_lag_grace_seconds=L1_LAG_GRACE_SECONDS,
        grace_alert_episodes=grace_episodes,
        grace_alert_max_sustained_seconds={
            al: round(s, 3) for al, s in grace_max_sustained_seconds.items()
        },
        grace_alert_seconds=GRACE_ALERT_SECONDS,
        l0_exit=l0_exit,
        l1_exit=l1_exit,
        m2_monitor_exit=mon_exit,
        phase11_monitor_exit=p11_mon_exit,
        l0_final_committed=l0_final_committed,
        l1_final_seq=l1_final_seq,
        l1_drained=l1_drained,
        queue_zero=queue_zero,
        cleanup_failures=cleanup_failures,
        cleanup_success=cleanup_success,
        trial_completed=trial_completed,
        trial_success=trial_success,
        exit_code=exit_code,
        clean_shutdown=(
            cleanup_success
            and l0_exit == 0
            and l1_drained
            and queue_zero
        ),
    )
    atomic(run_dir / "trial_runner_summary.json", summary)
    return summary


def exit_code_for_summary(summary: dict) -> int:
    """Return process exit code strictly reflecting trial_success and stop_reason."""
    if summary.get("trial_success"):
        return 0
    reason = str(summary.get("stop_reason") or "")
    if summary.get("cleanup_success"):
        if reason == "operator_signal_SIGTERM":
            return 143
        if reason == "operator_signal_SIGINT":
            return 130
    return 1


def main():
    a = argparse.ArgumentParser(
        description="Phase 11 fail-closed 6-hour engineering trial runner"
    )
    a.add_argument("run_dir", type=Path)
    a.add_argument("--config", type=Path, default=ROOT / "config/sony-phase11-6h.json")
    a.add_argument("--duration-seconds", type=int, default=MAX_TRIAL_SECONDS)
    a.add_argument("--expected-host", default="kk")
    a.add_argument("--expected-commit", required=True)
    a.add_argument("--expected-tree", required=True)
    a.add_argument("--prior-raw", type=Path, default=None)
    a.add_argument("--li-approval-token", default=None)
    a.add_argument("--dry-run", action="store_true")
    args = a.parse_args()

    # Formal runner NEVER skips network or git-clean checks.
    pf = phase11_preflight.run_preflight(
        repo_root=ROOT,
        config_path=args.config,
        target_run_dir=args.run_dir,
        expected_host=args.expected_host,
        expected_commit=args.expected_commit,
        expected_tree=args.expected_tree,
        prior_raw_dir=args.prior_raw,
        skip_network=False,
        skip_git_clean=False,
    )
    gate = validate_launch_gate(
        preflight_result=pf,
        li_approval_token=args.li_approval_token,
        duration_seconds=args.duration_seconds,
        expected_commit=args.expected_commit,
        expected_tree=args.expected_tree,
    )
    plan = dict(
        dry_run=args.dry_run,
        run_dir=str(args.run_dir),
        config=str(args.config),
        duration_seconds=args.duration_seconds,
        preflight_passed=pf["PREFLIGHT_PASSED"],
        executed_checks=pf["executed_checks"],
        passed_checks=pf["passed_checks"],
        not_applicable_checks=pf["not_applicable_checks"],
        prior_raw_checked=pf["prior_raw_checked"],
        critical_failures=pf["critical_failures"],
        launch_gate=gate,
    )
    if args.dry_run:
        print(json.dumps(plan, indent=2))
        raise SystemExit(0 if pf["PREFLIGHT_PASSED"] else 2)

    if not gate["allowed"]:
        print(json.dumps(plan, indent=2), file=sys.stderr)
        raise SystemExit(3)

    cfg = json.loads(args.config.read_text())
    warn_bytes = max(36 * GiB, int(cfg.get("disk_warning_bytes", 36 * GiB)))
    args.run_dir.mkdir(parents=True, exist_ok=False)
    (args.run_dir / ".m2-only").touch()
    atomic(args.run_dir / "preflight.json", pf)

    summary = supervise_trial(
        args.run_dir,
        duration_seconds=args.duration_seconds,
        disk_warning_bytes=warn_bytes,
        l0_cmd=[
            sys.executable,
            "-m",
            "m2.service",
            str(args.run_dir),
            "--config",
            str(args.config),
            "--service",
        ],
        l1_cmd=[
            sys.executable,
            "-m",
            "m2.processor",
            str(args.run_dir / "raw"),
            str(args.run_dir / "derived"),
            "--follow",
            "--compact",
        ],
        mon_cmd=[sys.executable, "-m", "m2.monitor", str(args.run_dir)],
        p11_mon_cmd=[
            sys.executable,
            str(ROOT / "scripts" / "phase11_monitor.py"),
            str(args.run_dir),
            str(args.run_dir / "telemetry"),
            "--interval",
            str(cfg.get("monitor_interval_seconds", 60)),
        ],
    )
    print(json.dumps(summary, indent=2))
    rc = exit_code_for_summary(summary)
    if rc != 0:
        raise SystemExit(rc)


if __name__ == "__main__":
    main()
