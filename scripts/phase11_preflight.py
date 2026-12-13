"""Phase 11 independent read-only Preflight Gate for 6-hour engineering trial.

Strictly read-only on system configuration, proxy settings, and historical data.
Never auto-fixes the environment, never modifies proxy, never deletes data.
Any critical failure rejects launch (PREFLIGHT_PASSED = False).
"""

import argparse
import asyncio
import importlib
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
from contextlib import closing
from pathlib import Path

from m2.audit import audit as audit_raw
from m2.monitor import check as monitor_check
from m2.readiness import GiB
from m2.service import atomic

POLY_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
POLY_REST_URL = "https://gamma-api.polymarket.com/markets/keyset?limit=1"
MIN_FREE_BYTES = 36 * GiB
HARD_RESERVE_BYTES = 30 * GiB


def _run_cmd(cmd, timeout=8):
    try:
        p = subprocess.run(
            cmd, capture_output=True, text=True, timeout=timeout, check=False
        )
        return p.returncode, p.stdout.strip(), p.stderr.strip()
    except (OSError, subprocess.SubprocessError) as exc:
        return -1, "", str(exc)


def _check_ws_sync(url, timeout=12):
    async def probe():
        from websockets.asyncio.client import connect

        async with connect(url, open_timeout=timeout, close_timeout=2, proxy=True) as ws:
            # Polymarket WS expects a valid market subscription frame before PING.
            await ws.send(json.dumps({"assets_ids": [], "type": "market"}))
            await ws.send("PING")
            try:
                msg = await asyncio.wait_for(ws.recv(), timeout=5)
                return True, f"connected, recv={str(msg)[:40]}"
            except TimeoutError:
                return True, "connected (handshake + subscription frame ok)"

    return asyncio.run(probe())


def _check_rest_sync(url, timeout=12):
    req = urllib.request.Request(
        url,
        headers={
            "Accept-Encoding": "identity",
            "Accept": "application/json",
            "User-Agent": "M2-isolated-probe/0.1",
        },
    )
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read(256)
        ms = round((time.monotonic() - t0) * 1000, 1)
        return resp.status, len(body), ms


def run_preflight(
    *,
    repo_root: Path,
    config_path: Path,
    target_run_dir: Path,
    expected_host: str = "kk",
    expected_commit: str | None = None,
    expected_tree: str | None = None,
    prior_raw_dir: Path | None = None,
    skip_network: bool = False,
    skip_git_clean: bool = False,
):
    checks = {}
    t_start = time.time_ns()

    def record(name, ok, detail, *, critical=True, executed=True):
        if not executed:
            checks[name] = dict(
                ok=None,
                status="NOT_APPLICABLE",
                executed=False,
                critical=False,
                detail=detail,
            )
        else:
            ok_b = bool(ok)
            checks[name] = dict(
                ok=ok_b,
                status="PASS" if ok_b else "FAIL",
                executed=True,
                critical=bool(critical),
                detail=detail,
            )

    # 1. Host identity
    host = socket.gethostname()
    record(
        "host_identity",
        host == expected_host,
        dict(actual=host, expected=expected_host),
    )

    # 2. Code version (git HEAD & Tree)
    rc_h, head, err_h = _run_cmd(["git", "-C", str(repo_root), "rev-parse", "HEAD"])
    rc_t, tree, _ = _run_cmd(["git", "-C", str(repo_root), "rev-parse", "HEAD^{tree}"])
    rc_s, dirty, _ = _run_cmd(["git", "-C", str(repo_root), "status", "--short"])
    git_ok = rc_h == 0 and rc_t == 0
    if expected_commit:
        git_ok = git_ok and head == expected_commit
    if expected_tree:
        git_ok = git_ok and tree == expected_tree
    if not skip_git_clean:
        git_ok = git_ok and dirty == ""
    record(
        "code_version",
        git_ok,
        dict(
            head=head,
            tree=tree,
            expected_commit=expected_commit,
            expected_tree=expected_tree,
            dirty=dirty,
            error=err_h or None,
        ),
    )

    # 3. Disk available space (>= 36 GiB warning floor)
    parent_dir = target_run_dir.parent
    probe_dir = parent_dir if parent_dir.exists() else Path("/")
    usage = shutil.disk_usage(probe_dir)
    record(
        "disk_free_space",
        usage.free >= MIN_FREE_BYTES,
        dict(
            path=str(probe_dir),
            free_bytes=usage.free,
            free_gib=round(usage.free / GiB, 3),
            min_required_gib=36.0,
        ),
    )

    # 4. 30 GiB hard reserve in config
    cfg = {}
    cfg_err = None
    try:
        cfg = json.loads(config_path.read_text())
    except (OSError, ValueError) as exc:
        cfg_err = str(exc)
    reserve = int(cfg.get("reserve_bytes", 0) or 0)
    record(
        "disk_hard_reserve",
        cfg_err is None and reserve >= HARD_RESERVE_BYTES,
        dict(
            config=str(config_path),
            reserve_bytes=reserve,
            reserve_gib=round(reserve / GiB, 3),
            required_min_gib=30.0,
            error=cfg_err,
        ),
    )

    # 5. System time sync (read-only)
    rc_c, out_c, _ = _run_cmd(["chronyc", "tracking"])
    if rc_c == 0:
        synced = "Leap status     : Normal" in out_c or "Stratum" in out_c
        time_detail = dict(source="chronyc", output=out_c.splitlines()[:6])
    else:
        rc_td, out_td, _ = _run_cmd(["timedatectl", "status"])
        if rc_td == 0:
            synced = "System clock synchronized: yes" in out_td
            time_detail = dict(source="timedatectl", output=out_td.splitlines()[:6])
        else:
            synced = True  # macOS / non-systemd fallback: report wall clock read-only
            time_detail = dict(
                source="fallback_wall_clock",
                utc_ns=time.time_ns(),
                note="chronyc/timedatectl unavailable on this OS",
            )
    record("time_sync", synced, time_detail, critical=(rc_c == 0 or rc_td == 0))

    # 6. WebSocket connectivity
    if skip_network:
        record("ws_connectivity", True, dict(skipped=True), critical=False)
    else:
        try:
            ws_ok, ws_msg = _check_ws_sync(POLY_WS_URL)
            record("ws_connectivity", ws_ok, dict(url=POLY_WS_URL, status=ws_msg))
        except Exception as exc:
            record("ws_connectivity", False, dict(url=POLY_WS_URL, error=str(exc)))

    # 7. REST connectivity
    if skip_network:
        record("rest_connectivity", True, dict(skipped=True), critical=False)
    else:
        try:
            code, nbytes, ms = _check_rest_sync(POLY_REST_URL)
            record(
                "rest_connectivity",
                code == 200 and nbytes > 0,
                dict(url=POLY_REST_URL, http_status=code, sample_bytes=nbytes, latency_ms=ms),
            )
        except Exception as exc:
            record("rest_connectivity", False, dict(url=POLY_REST_URL, error=str(exc)))

    # 8. Proxy config & status (strictly read-only!)
    env_https = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY")
    env_http = os.environ.get("http_proxy") or os.environ.get("HTTP_PROXY")
    rc_g1, gs_host, _ = _run_cmd(
        ["gsettings", "get", "org.gnome.system.proxy.https", "host"]
    )
    rc_g2, gs_port, _ = _run_cmd(
        ["gsettings", "get", "org.gnome.system.proxy.https", "port"]
    )
    proxy_detail = dict(
        env_https_proxy=env_https,
        env_http_proxy=env_http,
        gsettings_host=gs_host if rc_g1 == 0 else None,
        gsettings_port=gs_port if rc_g2 == 0 else None,
        modified=False,
    )
    record("proxy_readonly", True, proxy_detail, critical=False)

    # 9. Leftover M2 processes
    rc_ps, ps_out, _ = _run_cmd(["ps", "-eo", "pid,args"])
    my_pid = str(os.getpid())
    leftovers = []
    if rc_ps == 0:
        for line in ps_out.splitlines():
            parts = line.strip().split(None, 1)
            if len(parts) < 2:
                continue
            pid, cmd = parts
            if pid == my_pid:
                continue
            if any(tok in cmd for tok in ("m2.service", "m2.processor", "m2.monitor")):
                leftovers.append(line.strip())
    record(
        "no_m2_leftover_processes",
        rc_ps == 0 and not leftovers,
        dict(leftovers=leftovers),
    )

    # 10. Existing service & lockfile conflicts (M2 opens no listening port)
    lock_files = [
        str(p)
        for p in (
            target_run_dir / "raw" / ".writer.lock",
            target_run_dir / "derived" / "l1.lock",
        )
        if p.exists()
    ]
    record(
        "service_and_lock_check",
        not lock_files and not leftovers,
        dict(
            existing_locks=lock_files,
            active_m2_processes=len(leftovers),
            listening_ports_note="M2 exposes no listening network port; checks processes and lockfiles only",
        ),
    )

    # 11. Data directory permissions & non-overwrite guard
    parent_writable = parent_dir.exists() and os.access(parent_dir, os.W_OK | os.X_OK)
    target_fresh = not target_run_dir.exists()
    record(
        "data_dir_permissions",
        parent_writable and target_fresh,
        dict(
            parent_dir=str(parent_dir),
            parent_writable=parent_writable,
            target_run_dir=str(target_run_dir),
            target_does_not_exist=target_fresh,
        ),
    )

    # 12 & 13. Prior uncommitted transactions & Manifest state (if prior_raw_dir given)
    if prior_raw_dir is None:
        record(
            "prior_uncommitted_transactions",
            None,
            dict(
                checked=False,
                note="no --prior-raw directory supplied; not executed and not counted as PASS",
            ),
            critical=False,
            executed=False,
        )
        record(
            "manifest_state",
            None,
            dict(
                checked=False,
                note="no --prior-raw directory supplied; not executed and not counted as PASS",
            ),
            critical=False,
            executed=False,
        )
    else:
        mpath = prior_raw_dir / "manifest.sqlite"
        if not mpath.exists():
            record(
                "prior_uncommitted_transactions",
                False,
                dict(error=f"manifest missing: {mpath}"),
            )
            record("manifest_state", False, dict(error=f"manifest missing: {mpath}"))
        else:
            with closing(sqlite3.connect(mpath)) as db:
                open_sess = db.execute(
                    "select count(*) from sessions where state='OPEN'"
                ).fetchone()[0]
                prep_segs = db.execute(
                    "select count(*) from segments where status='PREPARED'"
                ).fetchone()[0]
            record(
                "prior_uncommitted_transactions",
                open_sess == 0 and prep_segs == 0,
                dict(open_sessions=open_sess, prepared_segments=prep_segs),
            )
            aud = audit_raw(prior_raw_dir, full_verify=False)
            cov = aud.get("manifest_coverage_of_physical_final_files", {})
            missing_committed = aud.get("missing_committed_files", [])
            unresolved_unindexed = aud.get("unresolved_unindexed_artifacts", [])
            dup_final_partial = aud.get("duplicate_final_and_partial", [])
            quarantined = aud.get("quarantined_segments", [])
            active_sessions = int(aud.get("active_sessions", 0) or 0)
            sessions = list(aud.get("sessions", []))
            open_session_ids = [
                s["session_id"] for s in sessions if s.get("state") == "OPEN"
            ]
            failed_session_ids = [
                s["session_id"] for s in sessions if s.get("state") == "FAILED"
            ]
            interrupted_session_ids = [
                s["session_id"] for s in sessions if s.get("state") == "INTERRUPTED"
            ]
            other_non_closed_ids = [
                s["session_id"]
                for s in sessions
                if s.get("state") not in ("CLOSED", "OPEN", "FAILED", "INTERRUPTED")
            ]
            crash_tail_unknown_ids = [
                s["session_id"] for s in sessions if s.get("crash_tail_unknown")
            ]
            unindexed_tail_sessions = [
                dict(
                    session_id=s["session_id"],
                    state=s.get("state"),
                    known_received_tail_not_indexed=s.get("known_received_tail_not_indexed"),
                )
                for s in sessions
                if (s.get("known_received_tail_not_indexed") or 0) > 0
            ]
            all_sessions_closed = bool(sessions) and all(
                s.get("state") == "CLOSED" for s in sessions
            )
            structural_ok = (
                not aud.get("issues")
                and aud.get("hash_checks", {}).get("failed", 0) == 0
                and not missing_committed
                and not unresolved_unindexed
                and not dup_final_partial
                and not quarantined
                and cov.get("unindexed_or_not_committed", 0) == 0
                and cov.get("numerator") == cov.get("denominator")
                and active_sessions == 0
                and all_sessions_closed
                and not open_session_ids
                and not failed_session_ids
                and not interrupted_session_ids
                and not other_non_closed_ids
                and not crash_tail_unknown_ids
                and not unindexed_tail_sessions
            )
            record(
                "manifest_state",
                structural_ok,
                dict(
                    verification_scope="structural_only_no_full_segment_sha256",
                    sha256_note="full_verify=False; all committed segment SHA256 hashes remain unchecked (structural check only)",
                    issues=len(aud.get("issues", [])),
                    manifest_committed=aud.get("manifest_committed", 0),
                    total_sessions=len(sessions),
                    all_sessions_closed=all_sessions_closed,
                    active_sessions=active_sessions,
                    open_sessions=len(open_session_ids),
                    open_session_ids=open_session_ids,
                    failed_sessions=len(failed_session_ids),
                    failed_session_ids=failed_session_ids,
                    interrupted_sessions=len(interrupted_session_ids),
                    interrupted_session_ids=interrupted_session_ids,
                    other_non_closed_session_ids=other_non_closed_ids,
                    crash_tail_unknown_sessions=len(crash_tail_unknown_ids),
                    crash_tail_unknown_session_ids=crash_tail_unknown_ids,
                    sessions_with_unindexed_tail=unindexed_tail_sessions,
                    missing_committed_files=missing_committed,
                    unresolved_unindexed_artifacts=unresolved_unindexed,
                    duplicate_final_and_partial=dup_final_partial,
                    quarantined_segments=quarantined,
                    manifest_coverage_of_physical_final_files=cov,
                    hash_checks=aud.get("hash_checks", {}),
                ),
            )

    # 14. Python environment & dependencies
    deps = {}
    for mod in ("websockets", "m2.service", "m2.processor", "m2.monitor", "m2.readiness"):
        try:
            importlib.import_module(mod)
            deps[mod] = True
        except Exception as exc:
            deps[mod] = str(exc)
    zstd_bin = shutil.which("zstd")
    py_ok = (
        sys.version_info >= (3, 11)
        and all(v is True for v in deps.values())
        and zstd_bin is not None
    )
    record(
        "python_env_and_deps",
        py_ok,
        dict(
            python=sys.version.split()[0],
            zstd=zstd_bin,
            modules=deps,
        ),
    )

    # 15. Auto-stop & anomaly alert capability (isolated temp check + p8_guard.py)
    guard_script = repo_root / "scripts" / "p8_guard.py"
    env = dict(os.environ, PYTHONPATH=str(repo_root / "src"))
    try:
        g_out = subprocess.check_output(
            [sys.executable, str(guard_script)],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=15,
            env=env,
        )
        g = json.loads(g_out)
        guard_ok = (
            g.get("reserve", 0) >= HARD_RESERVE_BYTES
            and g.get("states") == [["FAILED", "disk safety reserve"], ["CLOSED", None]]
            and g.get("rejected_after_stop") is True
            and g.get("verified") == dict(matched=1, failed=0, unchecked=0)
        )
    except Exception as exc:
        g = dict(error=str(exc))
        guard_ok = False

    with tempfile.TemporaryDirectory() as tmp:
        td = Path(tmp)
        (td / "derived").mkdir()
        now = time.time_ns()
        atomic(
            td / "l0.json",
            dict(
                utc_ns=now,
                session="pf",
                phase="stopped",
                failure="injected",
                stats={"committed": 1},
                selected=8,
                planned_tokens=16,
            ),
        )
        atomic(
            td / "derived" / "l1.json",
            dict(utc_ns=now, session="pf", seq=1, planned_tokens=16),
        )
        mon = monitor_check(td, now)
        alert_ok = (
            "L0 stopped" in mon["operational_alerts"]
            and mon["engineering_live_ok"] is False
        )
    record(
        "auto_stop_and_alert_capability",
        guard_ok and alert_ok,
        dict(disk_guard_ok=guard_ok, alert_check_ok=alert_ok, guard_proof=g),
    )

    critical_failures = sorted(
        k for k, v in checks.items() if v["executed"] and v["critical"] and not v["ok"]
    )
    warnings = sorted(
        k for k, v in checks.items() if v["executed"] and not v["critical"] and not v["ok"]
    )
    not_applicable_checks = sorted(
        k for k, v in checks.items() if not v["executed"]
    )
    executed_checks = sum(1 for v in checks.values() if v["executed"])
    passed_checks = sum(
        1 for v in checks.values() if v["executed"] and v["ok"] is True
    )
    return dict(
        utc_ns=t_start,
        PREFLIGHT_PASSED=not critical_failures,
        critical_failures=critical_failures,
        warnings=warnings,
        total_checks=len(checks),
        executed_checks=executed_checks,
        passed_checks=passed_checks,
        not_applicable_checks=not_applicable_checks,
        prior_raw_checked=prior_raw_dir is not None,
        checks=checks,
        authorized_to_launch=False,
        note="Preflight pass alone NEVER authorizes launch; explicit Li approval required.",
    )


def main():
    a = argparse.ArgumentParser(description="Phase 11 read-only 6-hour trial preflight")
    a.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    a.add_argument("--config", type=Path, required=True)
    a.add_argument("--target-run-dir", type=Path, required=True)
    a.add_argument("--expected-host", default="kk")
    a.add_argument("--expected-commit", default=None)
    a.add_argument("--expected-tree", default=None)
    a.add_argument("--prior-raw", type=Path, default=None)
    a.add_argument("--skip-network", action="store_true")
    a.add_argument("--skip-git-clean", action="store_true")
    a.add_argument("--out", type=Path, default=None)
    args = a.parse_args()

    res = run_preflight(
        repo_root=args.repo,
        config_path=args.config,
        target_run_dir=args.target_run_dir,
        expected_host=args.expected_host,
        expected_commit=args.expected_commit,
        expected_tree=args.expected_tree,
        prior_raw_dir=args.prior_raw,
        skip_network=args.skip_network,
        skip_git_clean=args.skip_git_clean,
    )
    text = json.dumps(res, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    print(text)
    if not res["PREFLIGHT_PASSED"]:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
