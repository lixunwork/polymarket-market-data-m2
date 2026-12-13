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
    l0_stop_timeout: float = 30.0,
    l1_drain_timeout: float = 60.0,
    final_monitor_wait: float = 5.0,
    child_stop_timeout: float = 10.0,
    poll_interval: float = 2.0,
):
    """Run and supervise all 4 trial child processes with unified signal handling."""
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

    try:
        l0 = subprocess.Popen(l0_cmd)
        t0 = time.monotonic()
        while not (run_dir / "l0.json").exists():
            if sig_state["received"]:
                stop_reason = f"operator_signal_{sig_state['received']}"
                break
            if time.monotonic() - t0 > l0_init_timeout or l0.poll() is not None:
                stop_reason = "l0_init_failed"
                break
            time.sleep(0.1)

        if stop_reason == "scheduled_duration_reached":
            l1 = subprocess.Popen(l1_cmd)
            mon = subprocess.Popen(mon_cmd)
            p11_mon = subprocess.Popen(p11_mon_cmd)

            deadline = time.monotonic() + duration_seconds
            while time.monotonic() < deadline:
                if sig_state["received"]:
                    stop_reason = f"operator_signal_{sig_state['received']}"
                    break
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
                health = _read_json(run_dir / "health.json")
                op_alerts = health.get("operational_alerts") or []
                # Trigger controlled stop on real operational faults (ignore
                # transient startup before L1 has written its first heartbeat).
                if op_alerts and (run_dir / "derived" / "l1.json").exists():
                    stop_reason = "operational_fault:" + ",".join(op_alerts)
                    break
                time.sleep(poll_interval)
    finally:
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
    trial_completed = stop_reason == "scheduled_duration_reached"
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
