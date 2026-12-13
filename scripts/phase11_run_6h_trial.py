"""Phase 11 supervised 6-hour engineering trial runner (FAIL-CLOSED by default).

Refuses to start unless BOTH:
  1. Independent read-only Preflight passes (PREFLIGHT_PASSED == True).
  2. Explicit --li-approval-token is supplied on the command line.

Hard-capped at 21,600 seconds (6 hours). Never permits 14-day collection.
Monitors real-time disk free space (>= 36 GiB warning stop floor) and triggers
graceful SIGTERM shutdown, L1 drain, and post-stop verification.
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
):
    """Fail-closed launch authorization gate."""
    reasons = []
    if not preflight_result.get("PREFLIGHT_PASSED"):
        reasons.append(
            "preflight_failed:" + ",".join(preflight_result.get("critical_failures", []))
        )
    if not li_approval_token or len(li_approval_token.strip()) < 8:
        reasons.append("missing_explicit_li_approval_token")
    if not 60 <= duration_seconds <= MAX_TRIAL_SECONDS:
        reasons.append(f"duration_out_of_bounds(60..{MAX_TRIAL_SECONDS})")
    return dict(allowed=not reasons, reasons=reasons)


def main():
    a = argparse.ArgumentParser(
        description="Phase 11 fail-closed 6-hour engineering trial runner"
    )
    a.add_argument("run_dir", type=Path)
    a.add_argument("--config", type=Path, default=ROOT / "config/sony-phase11-6h.json")
    a.add_argument("--duration-seconds", type=int, default=MAX_TRIAL_SECONDS)
    a.add_argument("--expected-host", default="kk")
    a.add_argument("--expected-commit", default=None)
    a.add_argument("--li-approval-token", default=None)
    a.add_argument("--dry-run", action="store_true")
    a.add_argument("--skip-network", action="store_true")
    a.add_argument("--skip-git-clean", action="store_true")
    args = a.parse_args()

    pf = phase11_preflight.run_preflight(
        repo_root=ROOT,
        config_path=args.config,
        target_run_dir=args.run_dir,
        expected_host=args.expected_host,
        expected_commit=args.expected_commit,
        skip_network=args.skip_network,
        skip_git_clean=args.skip_git_clean,
    )
    gate = validate_launch_gate(
        preflight_result=pf,
        li_approval_token=args.li_approval_token,
        duration_seconds=args.duration_seconds,
    )
    plan = dict(
        dry_run=args.dry_run,
        run_dir=str(args.run_dir),
        config=str(args.config),
        duration_seconds=args.duration_seconds,
        preflight_passed=pf["PREFLIGHT_PASSED"],
        critical_failures=pf["critical_failures"],
        launch_gate=gate,
    )
    if args.dry_run:
        print(json.dumps(plan, indent=2))
        raise SystemExit(0 if pf["PREFLIGHT_PASSED"] else 2)

    if not gate["allowed"]:
        print(json.dumps(plan, indent=2), file=sys.stderr)
        raise SystemExit(3)

    # Launch supervised L0 (--service) + L1 (--follow --compact) + m2.monitor + phase11_monitor
    cfg = json.loads(args.config.read_text())
    warn_bytes = max(36 * GiB, int(cfg.get("disk_warning_bytes", 36 * GiB)))
    args.run_dir.mkdir(parents=True, exist_ok=False)
    (args.run_dir / ".m2-only").touch()
    atomic(args.run_dir / "preflight.json", pf)

    l0 = l1 = mon = p11_mon = None
    stop_reason = "scheduled_duration_reached"
    try:
        l0 = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "m2.service",
                str(args.run_dir),
                "--config",
                str(args.config),
                "--service",
            ]
        )
        t0 = time.monotonic()
        while not (args.run_dir / "l0.json").exists():
            if time.monotonic() - t0 > 15 or l0.poll() is not None:
                raise RuntimeError("L0 failed to initialize l0.json within 15s")
            time.sleep(0.2)
        l1 = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "m2.processor",
                str(args.run_dir / "raw"),
                str(args.run_dir / "derived"),
                "--follow",
                "--compact",
            ]
        )
        mon = subprocess.Popen([sys.executable, "-m", "m2.monitor", str(args.run_dir)])
        p11_mon = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "scripts" / "phase11_monitor.py"),
                str(args.run_dir),
                str(args.run_dir / "telemetry"),
                "--interval",
                str(cfg.get("monitor_interval_seconds", 60)),
            ]
        )
        deadline = time.monotonic() + args.duration_seconds
        while time.monotonic() < deadline:
            if l0.poll() is not None:
                stop_reason = f"l0_exited_early_rc_{l0.returncode}"
                break
            if l1.poll() is not None:
                stop_reason = f"l1_exited_early_rc_{l1.returncode}"
                break
            if shutil.disk_usage(args.run_dir).free < warn_bytes:
                stop_reason = "disk_warning_threshold_36gib_reached"
                break
            time.sleep(2)
    finally:
        if l0 and l0.poll() is None:
            l0.send_signal(signal.SIGTERM)
            l0.wait(timeout=30)
        # Allow L1 to drain to final L0 committed seq before SIGTERM
        if l1 and l1.poll() is None and (args.run_dir / "l0.json").exists():
            l0_final = json.loads((args.run_dir / "l0.json").read_text())
            target_seq = l0_final.get("stats", {}).get("committed", 0)
            drain_deadline = time.monotonic() + 60
            while time.monotonic() < drain_deadline:
                l1_path = args.run_dir / "derived" / "l1.json"
                if l1_path.exists():
                    cur = json.loads(l1_path.read_text()).get("seq", 0)
                    if cur >= target_seq:
                        break
                time.sleep(0.5)
            l1.terminate()
            l1.wait(timeout=15)
        for proc in (p11_mon, mon):
            if proc and proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=10)
    atomic(
        args.run_dir / "trial_runner_summary.json",
        dict(
            stop_reason=stop_reason,
            l0_exit=l0.returncode if l0 else None,
            l1_exit=l1.returncode if l1 else None,
        ),
    )


if __name__ == "__main__":
    main()
