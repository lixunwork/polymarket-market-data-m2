import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from collections import namedtuple
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from m2.readiness import GiB
from m2.recorder import Recorder
from m2.service import atomic
import phase11_audit_6h
import phase11_monitor
import phase11_preflight
import phase11_run_6h_trial


def _write_stub(path: Path, code: str):
    path.write_text(textwrap.dedent(code).lstrip())
    return [sys.executable, str(path)]


class Phase11(unittest.TestCase):
    def test_preflight_pass_and_fail_closed_gates(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            target = w / "new_trial_run"
            cfg_path = ROOT / "config" / "sony-phase11-6h.json"

            res = phase11_preflight.run_preflight(
                repo_root=ROOT,
                config_path=cfg_path,
                target_run_dir=target,
                expected_host=socket.gethostname(),
                skip_network=True,
                skip_git_clean=True,
            )
            self.assertEqual(res["total_checks"], 15)
            self.assertEqual(res["executed_checks"], 13)
            self.assertEqual(res["passed_checks"], 13)
            self.assertFalse(res["prior_raw_checked"])
            self.assertEqual(
                res["not_applicable_checks"],
                ["manifest_state", "prior_uncommitted_transactions"],
            )
            self.assertEqual(res["checks"]["manifest_state"]["status"], "NOT_APPLICABLE")
            self.assertFalse(res["checks"]["manifest_state"]["executed"])
            self.assertIn("service_and_lock_check", res["checks"])
            self.assertNotIn("service_and_port_check", res["checks"])
            self.assertTrue(res["PREFLIGHT_PASSED"], res["critical_failures"])
            self.assertFalse(res["authorized_to_launch"])

            # Wrong host fails closed
            res_host = phase11_preflight.run_preflight(
                repo_root=ROOT,
                config_path=cfg_path,
                target_run_dir=target,
                expected_host="nonexistent-host-xyz",
                skip_network=True,
                skip_git_clean=True,
            )
            self.assertFalse(res_host["PREFLIGHT_PASSED"])
            self.assertIn("host_identity", res_host["critical_failures"])

            # Existing target run dir fails closed (no overwrite!)
            target.mkdir()
            res_exist = phase11_preflight.run_preflight(
                repo_root=ROOT,
                config_path=cfg_path,
                target_run_dir=target,
                expected_host=socket.gethostname(),
                skip_network=True,
                skip_git_clean=True,
            )
            self.assertFalse(res_exist["PREFLIGHT_PASSED"])
            self.assertIn("data_dir_permissions", res_exist["critical_failures"])
            target.rmdir()

            # Low disk (< 36 GiB) fails closed
            Usage = namedtuple("usage", ["total", "used", "free"])
            with patch(
                "phase11_preflight.shutil.disk_usage",
                return_value=Usage(100 * GiB, 70 * GiB, 30 * GiB),
            ):
                res_disk = phase11_preflight.run_preflight(
                    repo_root=ROOT,
                    config_path=cfg_path,
                    target_run_dir=target,
                    expected_host=socket.gethostname(),
                    skip_network=True,
                    skip_git_clean=True,
                )
            self.assertFalse(res_disk["PREFLIGHT_PASSED"])
            self.assertIn("disk_free_space", res_disk["critical_failures"])

            # Reserve < 30 GiB fails closed
            bad_cfg = w / "bad_cfg.json"
            bad_cfg.write_text(json.dumps(dict(reserve_bytes=10 * GiB)))
            res_res = phase11_preflight.run_preflight(
                repo_root=ROOT,
                config_path=bad_cfg,
                target_run_dir=target,
                expected_host=socket.gethostname(),
                skip_network=True,
                skip_git_clean=True,
            )
            self.assertFalse(res_res["PREFLIGHT_PASSED"])
            self.assertIn("disk_hard_reserve", res_res["critical_failures"])

    def test_monitor_rest_44_of_76_match_rate_and_hourly_aggregation(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            out_dir = w / "telemetry"
            t0 = 1_800_000_000_000_000_000
            ok = dict(numerator=100, denominator=100, failed=0)

            samples = []
            prev = None
            for i, (offset_s, recv, l1_seq, phase) in enumerate(
                [
                    (0, 1000, 1000, "running"),
                    (60, 70000, 70000, "running"),
                    (3660, 200000, 200000, "running"),
                    (3720, 260000, 260000, "stopped"),
                ]
            ):
                now = t0 + offset_s * 1_000_000_000
                atomic(
                    run_dir / "l0.json",
                    dict(
                        utc_ns=now,
                        session="s11",
                        phase=phase,
                        failure=None,
                        selected=8,
                        planned_tokens=16,
                        queued=0,
                        queued_bytes=0,
                        cpu_s=10.0 + i,
                        peak_rss_kib=60000 + i * 100,
                        stats=dict(
                            received=recv,
                            committed=recv,
                            queue_wait_max_ns=12000,
                        ),
                    ),
                )
                atomic(
                    run_dir / "derived" / "l1.json",
                    dict(
                        utc_ns=now,
                        session="s11",
                        seq=l1_seq,
                        planned_tokens=0 if phase == "stopped" else 16,
                        missing_snapshots=0,
                        cpu_s=5.0 + i,
                        peak_rss_kib=45000,
                        backlog=dict(queued=0, queued_bytes=0, oldest_wait_ns=0, wal_bytes=4096),
                        snapshots={"c1": [str(k) for k in range(16)]},
                        grades={"polymarket.B": recv, "disconnects": 1 if i >= 2 else 0},
                        strict_events=ok,
                        quote_checks=ok,
                        # Phase 9 counterexample: 44 matched, 32 unchecked, 0 failed, 76 total
                        rest_checks=dict(numerator=44, denominator=76, failed=0, unchecked=32),
                    ),
                )
                s = phase11_monitor.sample_once(run_dir, now, prev)
                samples.append(s)
                prev = s

            # P1 REST match rate MUST be 44/76 = 0.578947, NEVER 1.0!
            self.assertEqual(samples[1]["rest_checks_matched"], 44)
            self.assertEqual(samples[1]["rest_checks_unchecked"], 32)
            self.assertEqual(samples[1]["rest_checks_failed"], 0)
            self.assertEqual(samples[1]["rest_checks_total"], 76)
            self.assertAlmostEqual(samples[1]["rest_match_rate"], 44 / 76, places=5)
            self.assertLess(samples[1]["rest_match_rate"], 0.6)

            self.assertEqual(samples[1]["l0_rps"], 1150.0)
            self.assertEqual(samples[1]["core16_confirmed_tokens"], 16)
            self.assertTrue(samples[3]["engineering_live_ok"])
            self.assertIn("L0 stopped", samples[3]["lifecycle_alerts"])

            hourly = phase11_monitor.aggregate_hourly(samples)
            self.assertEqual(len(hourly), 2)
            self.assertEqual(hourly[0]["l0_received_delta"], 70000)
            self.assertEqual(hourly[1]["l0_received_delta"], 190000)

            out_samples = phase11_monitor.run_monitor(
                run_dir, out_dir, interval_s=0.01, max_samples=1
            )
            self.assertEqual(len(out_samples), 1)
            self.assertTrue((out_dir / "minute_metrics.jsonl").exists())
            self.assertTrue((out_dir / "hourly_summary_H1.json").exists())

    def test_runner_fail_closed_launch_gate_and_no_bypass_flags(self):
        pf_ok = dict(PREFLIGHT_PASSED=True, critical_failures=[])
        pf_bad = dict(PREFLIGHT_PASSED=False, critical_failures=["disk_free_space"])

        # Missing expected_commit / expected_tree -> blocked
        g0 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_ok,
            li_approval_token="LI-APPROVED-20261213",
            duration_seconds=21600,
        )
        self.assertFalse(g0["allowed"])
        self.assertIn("missing_expected_commit", g0["reasons"])
        self.assertIn("missing_expected_tree", g0["reasons"])

        # Missing Li approval token -> blocked
        g1 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_ok,
            li_approval_token=None,
            duration_seconds=21600,
            expected_commit="42315ef2be4e2b8f",
            expected_tree="912828df952ae2d0",
        )
        self.assertFalse(g1["allowed"])
        self.assertIn("missing_explicit_li_approval_token", g1["reasons"])

        # Failed preflight -> blocked
        g2 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_bad,
            li_approval_token="LI-APPROVED-20261213",
            duration_seconds=21600,
            expected_commit="42315ef2be4e2b8f",
            expected_tree="912828df952ae2d0",
        )
        self.assertFalse(g2["allowed"])

        # 14-day duration (> 21600s) -> blocked
        g3 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_ok,
            li_approval_token="LI-APPROVED-20261213",
            duration_seconds=14 * 86400,
            expected_commit="42315ef2be4e2b8f",
            expected_tree="912828df952ae2d0",
        )
        self.assertFalse(g3["allowed"])

        # Valid -> allowed
        g4 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_ok,
            li_approval_token="LI-APPROVED-20261213",
            duration_seconds=21600,
            expected_commit="42315ef2be4e2b8f",
            expected_tree="912828df952ae2d0",
        )
        self.assertTrue(g4["allowed"])

        # CLI MUST reject bypass flags --skip-network and --skip-git-clean
        for bad_flag in ("--skip-network", "--skip-git-clean"):
            p = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts" / "phase11_run_6h_trial.py"),
                    "/tmp/nonexistent_p11_test_dir",
                    "--expected-commit",
                    "42315ef2be4e2b8f",
                    "--expected-tree",
                    "912828df952ae2d0",
                    bad_flag,
                    "--dry-run",
                ],
                capture_output=True,
                text=True,
                env=dict(os.environ, PYTHONPATH=str(ROOT / "src")),
            )
            self.assertNotEqual(p.returncode, 0)
            self.assertIn("unrecognized arguments", p.stderr)

    def test_runner_real_subprocess_sigterm_clean_stop_and_drain(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            tel_dir = run_dir / "telemetry"

            l0_cmd = _write_stub(
                w / "stub_l0.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                def on_sig(_s, _f):
                    global stop
                    stop = True
                signal.signal(signal.SIGTERM, on_sig)
                def wr(phase, comm):
                    p.write_text(json.dumps(dict(
                        utc_ns=time.time_ns(), session="s_sig", phase=phase, failure=None,
                        selected=8, planned_tokens=16, queued=0, queued_bytes=0,
                        stats=dict(received=comm, committed=comm, ws_messages=comm, rejected=0),
                    )))
                wr("running", 10)
                while not stop:
                    time.sleep(0.05)
                wr("stopping", 20)
                time.sleep(0.15)
                wr("stopped", 25)
                """,
            )
            l1_cmd = _write_stub(
                w / "stub_l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                l0p = Path({str(run_dir / 'l0.json')!r})
                l1p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                def on_sig(_s, _f):
                    global stop
                    stop = True
                signal.signal(signal.SIGTERM, on_sig)
                seq = 0
                while not stop:
                    if l0p.exists():
                        d = json.loads(l0p.read_text())
                        target = d["stats"]["committed"]
                        if seq < target:
                            seq = target
                        l1p.write_text(json.dumps(dict(
                            utc_ns=time.time_ns(), session="s_sig", seq=seq,
                            planned_tokens=0 if d["phase"] == "stopped" else 16,
                            backlog=dict(queued=0, queued_bytes=0, wal_bytes=4096),
                            rest_checks=dict(numerator=44, denominator=76, failed=0, unchecked=32),
                        )))
                    time.sleep(0.05)
                """,
            )
            mon_cmd = _write_stub(
                w / "stub_mon.py",
                f"""
                import json, signal, time
                from pathlib import Path
                hp = Path({str(run_dir / 'health.json')!r})
                stop = False
                def on_sig(_s, _f):
                    global stop
                    stop = True
                signal.signal(signal.SIGTERM, on_sig)
                while not stop:
                    hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), operational_alerts=[], data_quality_alerts=[])))
                    time.sleep(0.05)
                """,
            )
            p11_mon_cmd = [
                sys.executable,
                str(ROOT / "scripts" / "phase11_monitor.py"),
                str(run_dir),
                str(tel_dir),
                "--interval",
                "0.1",
            ]

            # Send real SIGTERM to current process after 0.6s while supervise_trial runs
            def send_term():
                time.sleep(0.6)
                os.kill(os.getpid(), signal.SIGTERM)

            t = threading.Thread(target=send_term, daemon=True)
            t.start()
            summary = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=20,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=p11_mon_cmd,
                poll_interval=0.1,
                final_monitor_wait=2.0,
            )
            t.join(timeout=2)
            self.assertEqual(summary["stop_reason"], "operator_signal_SIGTERM")
            self.assertEqual(summary["l0_exit"], 0)
            self.assertEqual(summary["l0_final_committed"], 25)
            self.assertEqual(summary["l1_final_seq"], 25)
            self.assertTrue(summary["l1_drained"])
            self.assertTrue(summary["queue_zero"])
            self.assertTrue(summary["cleanup_success"], summary)
            self.assertFalse(summary["trial_completed"])
            self.assertFalse(summary["trial_success"])
            self.assertEqual(summary["exit_code"], 143)
            self.assertTrue(summary["clean_shutdown"], summary)
            self.assertEqual(summary["cleanup_failures"], [])
            # Verify phase11_monitor captured final stopped sample!
            lines = (tel_dir / "minute_metrics.jsonl").read_text().strip().splitlines()
            self.assertGreaterEqual(len(lines), 1)
            last_sample = json.loads(lines[-1])
            self.assertEqual(last_sample["l0_phase"], "stopped")
            self.assertEqual(last_sample["l1_processed"], 25)

    def test_runner_detects_monitor_early_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                """,
            )
            l1_cmd = _write_stub(
                w / "l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=5, backlog=dict(queued=0, queued_bytes=0))))
                while not stop: time.sleep(0.05)
                """,
            )
            # Monitor crashes immediately with exit code 1!
            mon_cmd = _write_stub(w / "mon.py", "import sys, time\ntime.sleep(0.2)\nsys.exit(1)\n")
            p11_cmd = _write_stub(w / "p11.py", "import signal, time\ns = False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n")
            summary = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=20,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=p11_cmd,
                poll_interval=0.1,
                final_monitor_wait=0.5,
            )
            self.assertEqual(summary["stop_reason"], "m2_monitor_exited_early_rc_1")
            self.assertEqual(summary["m2_monitor_exit"], 1)
            self.assertTrue(summary["l1_drained"])
            self.assertTrue(summary["cleanup_success"])
            self.assertFalse(summary["trial_completed"])
            self.assertFalse(summary["trial_success"])
            self.assertEqual(summary["exit_code"], 1)

    def test_runner_stops_on_operational_fault_but_not_data_quality_alert(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                """,
            )
            l1_cmd = _write_stub(
                w / "l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=5, backlog=dict(queued=0, queued_bytes=0))))
                while not stop: time.sleep(0.05)
                """,
            )
            # First emits data_quality_alerts only (must NOT stop), then operational_alerts (MUST stop!)
            mon_cmd = _write_stub(
                w / "mon.py",
                f"""
                import json, signal, time
                from pathlib import Path
                hp = Path({str(run_dir / 'health.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), operational_alerts=[], data_quality_alerts=["C events observed"])))
                time.sleep(0.3)
                hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), operational_alerts=["disk warning"], data_quality_alerts=["C events observed"])))
                while not stop: time.sleep(0.05)
                """,
            )
            p11_cmd = _write_stub(w / "p11.py", "import signal, time\ns = False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n")
            summary = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=20,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=p11_cmd,
                poll_interval=0.1,
                final_monitor_wait=0.5,
            )
            self.assertEqual(summary["stop_reason"], "operational_fault:disk warning")
            self.assertTrue(summary["l1_drained"])
            self.assertTrue(summary["cleanup_success"])
            self.assertFalse(summary["trial_completed"])
            self.assertFalse(summary["trial_success"])
            self.assertEqual(summary["exit_code"], 1)

    def test_l1_lag_requires_sustained_grace_but_session_mismatch_is_instant(self):
        decide = phase11_run_6h_trial.operational_stop_decision
        grace = phase11_run_6h_trial.GRACE_ALERT_SECONDS
        # Transient lag spike (2026-12-14 rollover burst) must not stop.
        stop, since = decide(["L1 lag"], stage="RUNNING", grace_since={}, now_mono=100.0)
        self.assertIsNone(stop)
        self.assertEqual(since, {"L1 lag": 100.0})
        stop, since = decide(["L1 lag"], stage="RUNNING", grace_since=since, now_mono=100.0 + grace["L1 lag"] - 1)
        self.assertIsNone(stop)
        # Clearing resets the timer; a later spike starts a fresh episode.
        stop, since = decide([], stage="RUNNING", grace_since=since, now_mono=200.0)
        self.assertIsNone(stop)
        self.assertEqual(since, {})
        # Sustained lag at/after grace stops.
        stop, _ = decide(["L1 lag"], stage="RUNNING", grace_since={"L1 lag": 300.0}, now_mono=300.0 + grace["L1 lag"])
        self.assertEqual(stop, "operational_fault:L1 lag")
        # Incomplete discovery (plan retained, retrying) gets its own grace.
        disc = "incomplete discovery, no silent removal of existing group"
        stop, since = decide([disc], stage="RUNNING", grace_since={}, now_mono=0.0)
        self.assertIsNone(stop)
        stop, _ = decide([disc], stage="RUNNING", grace_since=since, now_mono=grace[disc] - 1)
        self.assertIsNone(stop)
        stop, _ = decide([disc], stage="RUNNING", grace_since=since, now_mono=grace[disc])
        self.assertEqual(stop, "operational_fault:" + disc)
        # Session mismatch and other faults stop immediately, even with lag.
        for alerts in (["L1 session mismatch"], ["L1 lag", "disk warning"]):
            stop, _ = decide(alerts, stage="RUNNING", grace_since={"L1 lag": 100.0}, now_mono=101.0)
            self.assertTrue(stop.startswith("operational_fault:"))
            self.assertNotEqual(stop, "operational_fault:L1 lag")
        # Startup transients still tolerated; grace applies in startup too.
        stop, since = decide(
            ["empty market selection", "L1 lag"],
            stage="MARKET_INITIALIZING",
            grace_since={},
            now_mono=50.0,
        )
        self.assertIsNone(stop)
        self.assertEqual(since, {"L1 lag": 50.0})

    def test_runner_l1_drain_timeout_and_forced_child_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=100, committed=100, ws_messages=100))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=100, committed=100, ws_messages=100))))
                """,
            )
            # Stuck L1: stays at seq=10 (<100) AND ignores SIGTERM -> must trigger drain timeout + SIGKILL!
            l1_cmd = _write_stub(
                w / "l1_stuck.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=10, backlog=dict(queued=90, queued_bytes=900))))
                while True: time.sleep(0.1)
                """,
            )
            mon_cmd = _write_stub(
                w / "mon.py",
                f"""
                import json, signal, time
                from pathlib import Path
                hp = Path({str(run_dir / 'health.json')!r})
                s = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))
                while not s:
                    hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), alerts=[], operational_alerts=[])))
                    time.sleep(0.05)
                """,
            )
            p11_cmd = _write_stub(w / "p11.py", "import signal, time\ns = False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n")
            summary = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=0.3,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=p11_cmd,
                l1_drain_timeout=0.4,
                final_monitor_wait=0.2,
                child_stop_timeout=0.4,
                poll_interval=0.1,
            )
            self.assertFalse(summary["l1_drained"])
            self.assertFalse(summary["clean_shutdown"])
            self.assertTrue(any("l1_drain_incomplete" in f for f in summary["cleanup_failures"]))
            self.assertIn("l1_sigterm_timeout_killed", summary["cleanup_failures"])
            # Other children were STILL cleaned up despite L1 timeout!
            self.assertIsNotNone(summary["m2_monitor_exit"])
            self.assertIsNotNone(summary["phase11_monitor_exit"])

    def test_six_hour_audit_outputs_all_12_dimensions_and_detects_l1_unsynced(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            exp = w / "export"
            rep = w / "report"
            out = w / "audit_out"
            (exp / "raw").mkdir(parents=True)
            rep.mkdir()

            with Recorder(exp / "raw") as rec:
                sess_id = rec.session
                rec.receive("polymarket", "ws_message", "c1", b"PONG")

            atomic(
                exp / "l0.json",
                dict(
                    session=sess_id,
                    phase="stopped",
                    failure=None,
                    queued=0,
                    queued_bytes=0,
                    stats=dict(received=1, committed=1, rejected=0),
                ),
            )
            atomic(
                exp / "online-l1.json",
                dict(
                    session=sess_id,
                    seq=1,
                    backlog=dict(queued=0, queued_bytes=0),
                    rest_checks=dict(numerator=44, denominator=76, failed=0, unchecked=32),
                ),
            )
            atomic(
                rep / "summary.json",
                dict(records=1, segments=1, unresolved=[], grades=dict(B=1, C=0, disconnects=0)),
            )
            atomic(
                rep / "controls.json",
                [dict(kind="connection_open", conn="c1", mono=100)],
            )
            atomic(
                rep / "assessment.json",
                dict(
                    gates=dict(
                        ENGINEERING_TRIAL_READY=True,
                        STRICT_RESEARCH_READY=False,
                        checks=dict(stop=True, replay=True),
                        research_blockers=["source_integrity", "full_depth"],
                    ),
                    coverage=dict(
                        planned_ns=10_000_000_000,
                        B_ns=8_000_000_000,
                        A_ns=0,
                        longest_B_ns=8_000_000_000,
                        epochs=[
                            dict(
                                planned_ns=10_000_000_000,
                                B_ns=8_000_000_000,
                                A_ns=0,
                                longest_B_ns=8_000_000_000,
                                max_gap_ns=2_000_000_000,
                                split_ns=0,
                                rotation_wait_ns=0,
                                rotation_only_ns=0,
                                entering=[],
                                token_B_ns={str(i): 8_000_000_000 for i in range(16)},
                                lost_token_ns={},
                            )
                        ],
                    ),
                    health_samples=[dict(session=sess_id, l0_phase="stopped", alerts=["L0 stopped"], l0_committed=1, l1_seq=1)],
                ),
            )
            res = phase11_audit_6h.audit_stopped_trial(exp, rep, out, full_verify=True)
            self.assertTrue(res["audit_complete"])
            self.assertEqual(res["audit_status"], "COMPLETE")
            self.assertTrue(res["l0_l1_stop_consistency"]["passed"])
            self.assertEqual(res["local_persistence_integrity"]["status"], "PASSED")
            self.assertEqual(res["upstream_source_integrity"]["status"], "BLOCKED")
            self.assertFalse(res["STRICT_RESEARCH_READY"])

            # Now simulate L1 NOT caught up (seq=0 < committed=1) -> MUST mark INCOMPLETE!
            atomic(
                exp / "online-l1.json",
                dict(
                    session=sess_id,
                    seq=0,
                    backlog=dict(queued=1, queued_bytes=100),
                    rest_checks=dict(numerator=44, denominator=76, failed=0, unchecked=32),
                ),
            )
            res_bad = phase11_audit_6h.audit_stopped_trial(exp, rep, w / "audit_bad", full_verify=True)
            self.assertFalse(res_bad["audit_complete"])
            self.assertEqual(res_bad["audit_status"], "INCOMPLETE_L1_NOT_CAUGHT_UP")
            self.assertFalse(res_bad["l0_l1_stop_consistency"]["passed"])
            self.assertFalse(res_bad["ENGINEERING_TRIAL_READY"])

    def test_preflight_structural_manifest_checks_and_not_applicable(self):
        import sqlite3
        from contextlib import closing

        cfg_path = ROOT / "config" / "sony-phase11-6h.json"

        def _make_clean_raw(base: Path):
            raw = base / "raw"
            raw.mkdir(parents=True)
            with Recorder(raw) as rec:
                rec.receive("polymarket", "ws_message", "c1", b"PONG")
            return raw

        def _pf(raw_dir: Path | None, target: Path):
            return phase11_preflight.run_preflight(
                repo_root=ROOT,
                config_path=cfg_path,
                target_run_dir=target,
                expected_host=socket.gethostname(),
                prior_raw_dir=raw_dir,
                skip_network=True,
                skip_git_clean=True,
            )

        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            # Clean prior raw -> 15/15 executed & passed, sha256_note explicitly states unchecked
            raw_ok = _make_clean_raw(w / "ok")
            r_ok = _pf(raw_ok, w / "t_ok")
            self.assertTrue(r_ok["PREFLIGHT_PASSED"], r_ok["critical_failures"])
            self.assertEqual(r_ok["executed_checks"], 15)
            self.assertEqual(r_ok["passed_checks"], 15)
            self.assertTrue(r_ok["prior_raw_checked"])
            ms = r_ok["checks"]["manifest_state"]["detail"]
            self.assertEqual(ms["verification_scope"], "structural_only_no_full_segment_sha256")
            self.assertIn("unchecked", ms["sha256_note"])
            self.assertEqual(ms["hash_checks"]["unchecked"], 1)

            # 1. Missing committed segment file -> FAIL
            raw_miss = _make_clean_raw(w / "miss")
            seg = next((raw_miss / "segments").glob("*.seg"))
            seg.unlink()
            r_miss = _pf(raw_miss, w / "t_miss")
            self.assertFalse(r_miss["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_miss["critical_failures"])
            self.assertTrue(r_miss["checks"]["manifest_state"]["detail"]["missing_committed_files"])

            # 2. Unresolved unindexed .seg artifact -> FAIL
            raw_unidx = _make_clean_raw(w / "unidx")
            (raw_unidx / "segments" / "orphan_unindexed.seg").write_bytes(b"junk")
            r_unidx = _pf(raw_unidx, w / "t_unidx")
            self.assertFalse(r_unidx["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_unidx["critical_failures"])
            self.assertIn(
                "orphan_unindexed.seg",
                r_unidx["checks"]["manifest_state"]["detail"]["unresolved_unindexed_artifacts"],
            )

            # 3. Duplicate final + .part -> FAIL
            raw_dup = _make_clean_raw(w / "dup")
            seg_d = next((raw_dup / "segments").glob("*.seg"))
            (raw_dup / "segments" / (seg_d.name + ".part")).write_bytes(b"partial")
            r_dup = _pf(raw_dup, w / "t_dup")
            self.assertFalse(r_dup["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_dup["critical_failures"])
            self.assertTrue(r_dup["checks"]["manifest_state"]["detail"]["duplicate_final_and_partial"])

            # 4. Quarantined segment -> FAIL
            raw_q = _make_clean_raw(w / "quar")
            with closing(sqlite3.connect(raw_q / "manifest.sqlite")) as db:
                db.execute("update segments set status='QUARANTINED'")
                db.commit()
            r_q = _pf(raw_q, w / "t_q")
            self.assertFalse(r_q["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_q["critical_failures"])
            self.assertTrue(r_q["checks"]["manifest_state"]["detail"]["quarantined_segments"])

            # 5. Active OPEN session -> FAIL
            raw_open = _make_clean_raw(w / "open")
            with closing(sqlite3.connect(raw_open / "manifest.sqlite")) as db:
                db.execute("update sessions set state='OPEN'")
                db.commit()
            r_open = _pf(raw_open, w / "t_open")
            self.assertFalse(r_open["PREFLIGHT_PASSED"])
            self.assertIn("prior_uncommitted_transactions", r_open["critical_failures"])
            self.assertIn("manifest_state", r_open["critical_failures"])
            self.assertEqual(r_open["checks"]["manifest_state"]["detail"]["active_sessions"], 1)
            self.assertEqual(r_open["checks"]["manifest_state"]["detail"]["open_sessions"], 1)

            # 6. FAILED historical session -> FAIL (with count & session_id)
            raw_fail = _make_clean_raw(w / "failed")
            with closing(sqlite3.connect(raw_fail / "manifest.sqlite")) as db:
                fail_sid = db.execute("select session_id from sessions").fetchone()[0]
                db.execute("update sessions set state='FAILED', reason='disk safety reserve'")
                db.commit()
            r_fail = _pf(raw_fail, w / "t_fail")
            self.assertFalse(r_fail["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_fail["critical_failures"])
            d_fail = r_fail["checks"]["manifest_state"]["detail"]
            self.assertFalse(d_fail["all_sessions_closed"])
            self.assertEqual(d_fail["failed_sessions"], 1)
            self.assertEqual(d_fail["failed_session_ids"], [fail_sid])

            # 7. INTERRUPTED historical session -> FAIL (with count, session_id & crash_tail_unknown)
            raw_int = _make_clean_raw(w / "interrupted")
            with closing(sqlite3.connect(raw_int / "manifest.sqlite")) as db:
                int_sid = db.execute("select session_id from sessions").fetchone()[0]
                db.execute("update sessions set state='INTERRUPTED', reason='recovered crash'")
                db.commit()
            r_int = _pf(raw_int, w / "t_int")
            self.assertFalse(r_int["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_int["critical_failures"])
            d_int = r_int["checks"]["manifest_state"]["detail"]
            self.assertFalse(d_int["all_sessions_closed"])
            self.assertEqual(d_int["interrupted_sessions"], 1)
            self.assertEqual(d_int["interrupted_session_ids"], [int_sid])
            self.assertEqual(d_int["crash_tail_unknown_session_ids"], [int_sid])

            # 8. INTERRUPTED with non-zero known_received_tail_not_indexed -> FAIL
            raw_tail = _make_clean_raw(w / "interrupted_tail")
            with closing(sqlite3.connect(raw_tail / "manifest.sqlite")) as db:
                tail_sid = db.execute("select session_id from sessions").fetchone()[0]
                db.execute(
                    "update sessions set state='INTERRUPTED', last_received_seq=10, reason='crash tail'"
                )
                db.commit()
            r_tail = _pf(raw_tail, w / "t_tail")
            self.assertFalse(r_tail["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_tail["critical_failures"])
            d_tail = r_tail["checks"]["manifest_state"]["detail"]
            self.assertEqual(d_tail["interrupted_sessions"], 1)
            self.assertEqual(len(d_tail["sessions_with_unindexed_tail"]), 1)
            self.assertEqual(d_tail["sessions_with_unindexed_tail"][0]["session_id"], tail_sid)
            self.assertEqual(
                d_tail["sessions_with_unindexed_tail"][0]["known_received_tail_not_indexed"],
                9,
            )

            # 9. CLOSED session with non-zero known_received_tail_not_indexed -> FAIL
            raw_ctail = _make_clean_raw(w / "closed_tail")
            with closing(sqlite3.connect(raw_ctail / "manifest.sqlite")) as db:
                ctail_sid = db.execute("select session_id from sessions").fetchone()[0]
                db.execute("update sessions set last_received_seq=5")
                db.commit()
            r_ctail = _pf(raw_ctail, w / "t_ctail")
            self.assertFalse(r_ctail["PREFLIGHT_PASSED"])
            self.assertIn("manifest_state", r_ctail["critical_failures"])
            self.assertEqual(
                r_ctail["checks"]["manifest_state"]["detail"]["sessions_with_unindexed_tail"][0]["session_id"],
                ctail_sid,
            )

    def test_audit_6h_all_9_counterexamples_never_pass(self):
        import sqlite3
        from contextlib import closing

        def _build_fixture(base: Path):
            exp = base / "export"
            rep = base / "report"
            (exp / "raw").mkdir(parents=True)
            rep.mkdir()
            with Recorder(exp / "raw") as rec:
                sess_id = rec.session
                rec.receive("polymarket", "ws_message", "c1", b"PONG")
            l0 = dict(
                session=sess_id,
                phase="stopped",
                failure=None,
                queued=0,
                queued_bytes=0,
                stats=dict(received=1, committed=1, rejected=0),
            )
            l1 = dict(
                session=sess_id,
                seq=1,
                backlog=dict(queued=0, queued_bytes=0),
                rest_checks=dict(numerator=44, denominator=76, failed=0, unchecked=32),
            )
            summary = dict(records=1, segments=1, unresolved=[], grades=dict(B=1, C=0, disconnects=0))
            assessment = dict(
                gates=dict(
                    ENGINEERING_TRIAL_READY=True,
                    # Intentionally set True to prove independent audit NEVER trusts stale green!
                    STRICT_RESEARCH_READY=True,
                    checks=dict(stop=True, replay=True),
                    research_blockers=[],
                ),
                coverage=dict(
                    planned_ns=10_000_000_000,
                    B_ns=8_000_000_000,
                    A_ns=0,
                    longest_B_ns=8_000_000_000,
                    epochs=[
                        dict(
                            planned_ns=10_000_000_000,
                            B_ns=8_000_000_000,
                            A_ns=0,
                            longest_B_ns=8_000_000_000,
                            max_gap_ns=2_000_000_000,
                            split_ns=0,
                            rotation_wait_ns=0,
                            rotation_only_ns=0,
                            entering=[],
                            token_B_ns={str(i): 8_000_000_000 for i in range(16)},
                            lost_token_ns={},
                        )
                    ],
                ),
                health_samples=[
                    dict(session=sess_id, l0_phase="stopped", alerts=["L0 stopped"], l0_committed=1, l1_seq=1)
                ],
            )
            atomic(exp / "l0.json", l0)
            atomic(exp / "online-l1.json", l1)
            atomic(rep / "summary.json", summary)
            atomic(rep / "controls.json", [])
            atomic(rep / "assessment.json", assessment)
            return exp, rep, sess_id, l0, l1, summary, assessment

        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            # Baseline valid fixture: audit_complete=True, ENGINEERING_TRIAL_READY=True,
            # but STRICT_RESEARCH_READY MUST STILL BE False (upstream BLOCKED / full_depth / core16 undefined)!
            exp0, rep0, *_ = _build_fixture(w / "base")
            r0 = phase11_audit_6h.audit_stopped_trial(exp0, rep0, w / "out_base", full_verify=True)
            self.assertTrue(r0["audit_complete"], r0["audit_incomplete_reasons"])
            self.assertTrue(r0["ENGINEERING_TRIAL_READY"])
            self.assertFalse(r0["STRICT_RESEARCH_READY"])

            cases = [
                "l0_running",
                "l0_failure_nonempty",
                "local_persistence_failed",
                "replay_false",
                "assessment_no_session",
                "assessment_session_mismatch",
                "manifest_session_not_closed",
                "l0_l1_seq_mismatch",
                "only_l1_queued_bytes_nonzero",
            ]
            for case in cases:
                exp, rep, sess_id, l0, l1, summary, assessment = _build_fixture(w / case)
                if case == "l0_running":
                    l0["phase"] = "running"
                    atomic(exp / "l0.json", l0)
                elif case == "l0_failure_nonempty":
                    l0["failure"] = "disk safety reserve"
                    atomic(exp / "l0.json", l0)
                elif case == "local_persistence_failed":
                    summary["records"] = 0
                    atomic(rep / "summary.json", summary)
                elif case == "replay_false":
                    assessment["gates"]["checks"]["replay"] = False
                    atomic(rep / "assessment.json", assessment)
                elif case == "assessment_no_session":
                    assessment["health_samples"] = []
                    atomic(rep / "assessment.json", assessment)
                elif case == "assessment_session_mismatch":
                    assessment["health_samples"] = [dict(session="wrong-session-id", l0_phase="stopped", alerts=[])]
                    atomic(rep / "assessment.json", assessment)
                elif case == "manifest_session_not_closed":
                    with closing(sqlite3.connect(exp / "raw" / "manifest.sqlite")) as db:
                        db.execute("update sessions set state='OPEN'")
                        db.commit()
                elif case == "l0_l1_seq_mismatch":
                    l1["seq"] = 0
                    atomic(exp / "online-l1.json", l1)
                elif case == "only_l1_queued_bytes_nonzero":
                    l1["backlog"] = dict(queued=0, queued_bytes=128)
                    atomic(exp / "online-l1.json", l1)

                res = phase11_audit_6h.audit_stopped_trial(exp, rep, w / f"out_{case}", full_verify=True)
                self.assertFalse(res["audit_complete"], f"{case} MUST NOT pass audit_complete")
                self.assertFalse(res["ENGINEERING_TRIAL_READY"], f"{case} MUST NOT be ENGINEERING_TRIAL_READY")
                self.assertFalse(res["STRICT_RESEARCH_READY"], f"{case} MUST NOT be STRICT_RESEARCH_READY")
                self.assertTrue(res["audit_incomplete_reasons"], f"{case} must record incomplete reasons")

    def test_runner_all_8_scenarios_cleanup_completed_success_and_exit_code(self):
        Usage = namedtuple("usage", ["total", "used", "free"])

        def _make_clean_stubs(w: Path, run_dir: Path, *, l1_qbytes: int = 0):
            l0_cmd = _write_stub(
                w / "l0.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                """,
            )
            l1_cmd = _write_stub(
                w / "l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=5, backlog=dict(queued=0, queued_bytes={l1_qbytes}))))
                while not stop: time.sleep(0.05)
                """,
            )
            mon_cmd = _write_stub(
                w / "mon.py",
                f"""
                import json, signal, time
                from pathlib import Path
                hp = Path({str(run_dir / 'health.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), operational_alerts=[], data_quality_alerts=[])))
                while not stop:
                    hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), operational_alerts=[], data_quality_alerts=[])))
                    time.sleep(0.05)
                """,
            )
            p11_cmd = _write_stub(
                w / "p11.py",
                "import signal, time\ns = False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n",
            )
            return l0_cmd, l1_cmd, mon_cmd, p11_cmd

        # 1. Full duration normal completion -> cleanup=True, completed=True, success=True, exit=0
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_c, l1_c, mon_c, p11_c = _make_clean_stubs(w, run_dir)
            s = phase11_run_6h_trial.supervise_trial(
                run_dir, duration_seconds=0.3, disk_warning_bytes=0,
                l0_cmd=l0_c, l1_cmd=l1_c, mon_cmd=mon_c, p11_mon_cmd=p11_c,
                poll_interval=0.05, final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "scheduled_duration_reached")
            self.assertTrue(s["cleanup_success"])
            self.assertTrue(s["trial_completed"])
            self.assertTrue(s["trial_success"])
            self.assertEqual(s["exit_code"], 0)

        # 2. Full duration but l1.backlog.queued_bytes > 0 -> queue_zero=False, success=False, exit=1
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_c, l1_c, mon_c, p11_c = _make_clean_stubs(w, run_dir, l1_qbytes=256)
            s = phase11_run_6h_trial.supervise_trial(
                run_dir, duration_seconds=0.3, disk_warning_bytes=0,
                l0_cmd=l0_c, l1_cmd=l1_c, mon_cmd=mon_c, p11_mon_cmd=p11_c,
                poll_interval=0.05, final_monitor_wait=0.2,
            )
            self.assertFalse(s["queue_zero"])
            self.assertFalse(s["cleanup_success"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

        # 3. phase11_monitor exits early rc=1 -> cleanup=True, completed=False, success=False, exit=1
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_c, l1_c, mon_c, _ = _make_clean_stubs(w, run_dir)
            p11_crash = _write_stub(w / "p11_crash.py", "import sys, time\ntime.sleep(0.15)\nsys.exit(1)\n")
            s = phase11_run_6h_trial.supervise_trial(
                run_dir, duration_seconds=10, disk_warning_bytes=0,
                l0_cmd=l0_c, l1_cmd=l1_c, mon_cmd=mon_c, p11_mon_cmd=p11_crash,
                poll_interval=0.05, final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "phase11_monitor_exited_early_rc_1")
            self.assertTrue(s["cleanup_success"])
            self.assertFalse(s["trial_completed"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

        # 4. L0 exits early rc=1 -> completed=False, success=False, exit=1
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            _, l1_c, mon_c, p11_c = _make_clean_stubs(w, run_dir)
            l0_crash = _write_stub(
                w / "l0_crash.py",
                f"""
                import json, sys, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                time.sleep(0.2)
                sys.exit(1)
                """,
            )
            s = phase11_run_6h_trial.supervise_trial(
                run_dir, duration_seconds=10, disk_warning_bytes=0,
                l0_cmd=l0_crash, l1_cmd=l1_c, mon_cmd=mon_c, p11_mon_cmd=p11_c,
                poll_interval=0.05, final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "l0_exited_early_rc_1")
            self.assertFalse(s["trial_completed"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

        # 5. L1 exits early rc=1 -> completed=False, success=False, exit=1
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_c, _, mon_c, p11_c = _make_clean_stubs(w, run_dir)
            l1_crash = _write_stub(
                w / "l1_crash.py",
                f"""
                import json, sys, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=5, backlog=dict(queued=0, queued_bytes=0))))
                time.sleep(0.15)
                sys.exit(1)
                """,
            )
            s = phase11_run_6h_trial.supervise_trial(
                run_dir, duration_seconds=10, disk_warning_bytes=0,
                l0_cmd=l0_c, l1_cmd=l1_crash, mon_cmd=mon_c, p11_mon_cmd=p11_c,
                poll_interval=0.05, final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "l1_exited_early_rc_1")
            self.assertFalse(s["trial_completed"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

        # 6. Disk warning threshold stop -> cleanup=True, completed=False, success=False, exit=1
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_c, l1_c, mon_c, p11_c = _make_clean_stubs(w, run_dir)
            with patch(
                "phase11_run_6h_trial.shutil.disk_usage",
                return_value=Usage(100 * GiB, 65 * GiB, 35 * GiB),
            ):
                s = phase11_run_6h_trial.supervise_trial(
                    run_dir, duration_seconds=10, disk_warning_bytes=36 * GiB,
                    l0_cmd=l0_c, l1_cmd=l1_c, mon_cmd=mon_c, p11_mon_cmd=p11_c,
                    poll_interval=0.05, final_monitor_wait=0.2,
                )
            self.assertEqual(s["stop_reason"], "disk_warning_threshold_36gib_reached")
            self.assertTrue(s["cleanup_success"])
            self.assertFalse(s["trial_completed"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

    def test_staged_startup_lifecycle_all_scenarios(self):
        """Verify 5-stage startup state machine: slow init, stale health, crashes, WS failure, timeouts, and real faults."""

        def _base_p11(w: Path):
            return _write_stub(
                w / "p11.py",
                "import signal, time\ns = False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n",
            )

        # 1 + 2 + 3 + 7: Slow market selection + slow first WS frame + delayed L1 + stale health.json -> transitions cleanly to RUNNING!
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0_slow.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                def wr(phase, sel, tok, ws, comm):
                    p.write_text(json.dumps(dict(
                        utc_ns=time.time_ns(), session="s_init", phase=phase, failure=None,
                        selected=sel, planned_tokens=tok, queued=0, queued_bytes=0,
                        stats=dict(received=comm, committed=comm, ws_messages=ws, rejected=0),
                    )))
                # Phase A: initial boot with empty market selection (reproduces real 23:57:37.15 state)
                wr("running", 0, 0, 0, 1)
                time.sleep(0.25)
                # Phase B: market selected (8 markets, 16 tokens), still waiting for first WS frame
                wr("running", 8, 16, 0, 14)
                time.sleep(0.25)
                # Phase C: first WS frame arrives!
                wr("running", 8, 16, 5, 25)
                while not stop:
                    wr("running", 8, 16, 5, 25)
                    time.sleep(0.05)
                wr("stopped", 8, 16, 5, 25)
                """,
            )
            l1_cmd = _write_stub(
                w / "l1_slow.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                # Delayed L1 startup (no l1.json for first 0.55s)
                time.sleep(0.55)
                while not stop:
                    p.write_text(json.dumps(dict(
                        utc_ns=time.time_ns(), session="s_init", seq=25,
                        backlog=dict(queued=0, queued_bytes=0),
                    )))
                    time.sleep(0.05)
                """,
            )
            mon_cmd = _write_stub(
                w / "mon_stale_then_fresh.py",
                f"""
                import json, signal, time
                from pathlib import Path
                hp = Path({str(run_dir / 'health.json')!r})
                l1p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                # Emit exact real-world t=0 startup alerts first
                hp.write_text(json.dumps(dict(
                    utc_ns=time.time_ns(),
                    alerts=["l1 heartbeat missing or corrupt", "empty market selection"],
                    operational_alerts=["l1 heartbeat missing or corrupt", "empty market selection", "session or progress unverified"],
                )))
                while not stop:
                    if l1p.exists():
                        hp.write_text(json.dumps(dict(
                            utc_ns=time.time_ns(), alerts=[], operational_alerts=[],
                        )))
                    time.sleep(0.05)
                """,
            )
            s = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=1.1,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=_base_p11(w),
                market_init_timeout=3.0,
                feed_init_timeout=3.0,
                l1_init_timeout=3.0,
                poll_interval=0.1,
                final_monitor_wait=0.2,
            )
            stage_names = [x["stage"] for x in s["startup_stages"]]
            self.assertEqual(
                stage_names,
                [
                    "PROCESS_STARTING",
                    "MARKET_INITIALIZING",
                    "FEED_INITIALIZING",
                    "L1_INITIALIZING",
                    "RUNNING",
                ],
            )
            self.assertTrue(s["reached_running"])
            self.assertGreater(s["total_startup_wait_s"], 0.4)
            self.assertIn("empty market selection", s["startup_raw_alerts_observed"])
            self.assertIn("l1 heartbeat missing or corrupt", s["startup_raw_alerts_observed"])
            self.assertTrue(s["trial_completed"])
            self.assertTrue(s["trial_success"], s)
            self.assertEqual(s["exit_code"], 0)

        # 4. Real L1 crash during initialization MUST stop immediately (never wait for timeout!)
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=0, planned_tokens=0, queued=0, queued_bytes=0, stats=dict(received=1, committed=1, ws_messages=0))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=0, planned_tokens=0, queued=0, queued_bytes=0, stats=dict(received=1, committed=1, ws_messages=0))))
                """,
            )
            l1_crash = _write_stub(w / "l1_crash.py", "import sys, time\ntime.sleep(0.1)\nsys.exit(1)\n")
            mon_cmd = _write_stub(w / "mon.py", "import signal, time\ns=False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n")
            s = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=10,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_crash,
                mon_cmd=mon_cmd,
                p11_mon_cmd=_base_p11(w),
                market_init_timeout=10.0,
                poll_interval=0.1,
                final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "l1_exited_early_rc_1")
            self.assertFalse(s["reached_running"])
            self.assertFalse(s["trial_completed"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

        # 5. WS connection failure (ws_messages stays 0) -> MUST fail closed on FEED_INITIALIZING timeout!
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0_nows.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=14, committed=14, ws_messages=0))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=14, committed=14, ws_messages=0))))
                """,
            )
            l1_cmd = _write_stub(
                w / "l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=14, backlog=dict(queued=0, queued_bytes=0))))
                while not stop: time.sleep(0.05)
                """,
            )
            mon_cmd = _write_stub(w / "mon.py", "import signal, time\ns=False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n")
            s = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=10,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=_base_p11(w),
                feed_init_timeout=0.4,
                poll_interval=0.1,
                final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "startup_timeout_FEED_INITIALIZING")
            self.assertEqual(s["final_stage"], "FEED_INITIALIZING")
            self.assertFalse(s["reached_running"])
            self.assertFalse(s["trial_completed"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

        # 6. Market selection timeout -> MUST fail closed!
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0_nomkt.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=0, planned_tokens=0, queued=0, queued_bytes=0, stats=dict(received=1, committed=1, ws_messages=0))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=0, planned_tokens=0, queued=0, queued_bytes=0, stats=dict(received=1, committed=1, ws_messages=0))))
                """,
            )
            l1_cmd = _write_stub(
                w / "l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=1, backlog=dict(queued=0, queued_bytes=0))))
                while not stop: time.sleep(0.05)
                """,
            )
            mon_cmd = _write_stub(w / "mon.py", "import signal, time\ns=False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n")
            s = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=10,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=_base_p11(w),
                market_init_timeout=0.4,
                poll_interval=0.1,
                final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "startup_timeout_MARKET_INITIALIZING")
            self.assertFalse(s["reached_running"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

        # 8. Real non-transient operational fault (endpoint blocked) during startup MUST stop immediately!
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0_blk.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, selected=0, planned_tokens=0, queued=0, queued_bytes=0, stats=dict(received=1, committed=1, ws_messages=0))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, selected=0, planned_tokens=0, queued=0, queued_bytes=0, stats=dict(received=1, committed=1, ws_messages=0))))
                """,
            )
            l1_cmd = _write_stub(
                w / "l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", seq=1, backlog=dict(queued=0, queued_bytes=0))))
                while not stop: time.sleep(0.05)
                """,
            )
            mon_cmd = _write_stub(
                w / "mon_blk.py",
                f"""
                import json, signal, time
                from pathlib import Path
                hp = Path({str(run_dir / 'health.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), alerts=["empty market selection", "endpoint blocked"], operational_alerts=["empty market selection", "endpoint blocked"])))
                while not stop: time.sleep(0.05)
                """,
            )
            s = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=10,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=_base_p11(w),
                market_init_timeout=10.0,
                poll_interval=0.1,
                final_monitor_wait=0.2,
            )
            self.assertEqual(s["stop_reason"], "operational_fault:endpoint blocked")
            self.assertFalse(s["reached_running"])
            self.assertFalse(s["trial_success"])
            self.assertEqual(s["exit_code"], 1)

    def test_running_duration_excludes_startup_and_strict_health_freshness(self):
        """P1-1: RUNNING gets full configured duration after init; P1-2: reject missing/stale/corrupt health.json."""

        def _base_p11(w: Path):
            return _write_stub(
                w / "p11.py",
                "import signal, time\ns = False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n",
            )

        # P1-1: Init takes ~0.55s, configured duration is 0.6s -> RUNNING MUST still run >= 0.6s!
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            run_dir = w / "run"
            (run_dir / "derived").mkdir(parents=True)
            l0_cmd = _write_stub(
                w / "l0.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'l0.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s_dur", phase="running", failure=None, selected=0, planned_tokens=0, queued=0, queued_bytes=0, stats=dict(received=1, committed=1, ws_messages=0))))
                time.sleep(0.55)
                while not stop:
                    p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s_dur", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=10, committed=10, ws_messages=5))))
                    time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s_dur", phase="stopped", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=10, committed=10, ws_messages=5))))
                """,
            )
            l1_cmd = _write_stub(
                w / "l1.py",
                f"""
                import json, signal, time
                from pathlib import Path
                p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                while not stop:
                    p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s_dur", seq=10, backlog=dict(queued=0, queued_bytes=0))))
                    time.sleep(0.05)
                """,
            )
            mon_cmd = _write_stub(
                w / "mon.py",
                f"""
                import json, signal, time
                from pathlib import Path
                hp = Path({str(run_dir / 'health.json')!r})
                stop = False
                signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                while not stop:
                    hp.write_text(json.dumps(dict(utc_ns=time.time_ns(), alerts=[], operational_alerts=[])))
                    time.sleep(0.05)
                """,
            )
            s = phase11_run_6h_trial.supervise_trial(
                run_dir,
                duration_seconds=0.6,
                disk_warning_bytes=0,
                l0_cmd=l0_cmd,
                l1_cmd=l1_cmd,
                mon_cmd=mon_cmd,
                p11_mon_cmd=_base_p11(w),
                market_init_timeout=3.0,
                feed_init_timeout=3.0,
                l1_init_timeout=3.0,
                poll_interval=0.1,
                final_monitor_wait=0.2,
            )
            self.assertTrue(s["reached_running"])
            self.assertIsInstance(s["running_started_at"], int)
            self.assertEqual(s["configured_duration_seconds"], 0.6)
            self.assertGreaterEqual(s["total_startup_wait_s"], 0.5)
            self.assertGreaterEqual(s["running_duration_seconds"], 0.6)
            self.assertTrue(s["trial_completed"])
            self.assertTrue(s["trial_success"], s)
            self.assertEqual(s["exit_code"], 0)

        # P1-2 counterexamples: missing utc_ns, stale utc_ns, corrupt JSON -> MUST NEVER enter RUNNING!
        for case, payload in [
            ("missing_utc_ns", json.dumps(dict(alerts=[], operational_alerts=[]))),
            ("stale_utc_ns", json.dumps(dict(utc_ns=1_000_000_000, alerts=[], operational_alerts=[]))),
            ("corrupt_json", "{corrupt_not_json"),
        ]:
            with tempfile.TemporaryDirectory() as tmp:
                w = Path(tmp)
                run_dir = w / "run"
                (run_dir / "derived").mkdir(parents=True)
                l0_cmd = _write_stub(
                    w / "l0.py",
                    f"""
                    import json, signal, time
                    from pathlib import Path
                    p = Path({str(run_dir / 'l0.json')!r})
                    stop = False
                    signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                    p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s_badh", phase="running", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                    while not stop: time.sleep(0.05)
                    p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s_badh", phase="stopped", failure=None, selected=8, planned_tokens=16, queued=0, queued_bytes=0, stats=dict(received=5, committed=5, ws_messages=5))))
                    """,
                )
                l1_cmd = _write_stub(
                    w / "l1.py",
                    f"""
                    import json, signal, time
                    from pathlib import Path
                    p = Path({str(run_dir / 'derived' / 'l1.json')!r})
                    stop = False
                    signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                    p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s_badh", seq=5, backlog=dict(queued=0, queued_bytes=0))))
                    while not stop: time.sleep(0.05)
                    """,
                )
                mon_cmd = _write_stub(
                    w / "mon_bad.py",
                    f"""
                    import signal, time
                    from pathlib import Path
                    hp = Path({str(run_dir / 'health.json')!r})
                    stop = False
                    signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('stop', True))
                    hp.write_text({payload!r})
                    while not stop: time.sleep(0.05)
                    """,
                )
                s = phase11_run_6h_trial.supervise_trial(
                    run_dir,
                    duration_seconds=5.0,
                    disk_warning_bytes=0,
                    l0_cmd=l0_cmd,
                    l1_cmd=l1_cmd,
                    mon_cmd=mon_cmd,
                    p11_mon_cmd=_base_p11(w),
                    l1_init_timeout=0.4,
                    poll_interval=0.1,
                    final_monitor_wait=0.2,
                )
                self.assertEqual(s["stop_reason"], "startup_timeout_L1_INITIALIZING", case)
                self.assertFalse(s["reached_running"], case)
                self.assertIsNone(s["running_started_at"], case)
                self.assertEqual(s["running_duration_seconds"], 0.0, case)
                self.assertFalse(s["trial_completed"], case)
                self.assertFalse(s["trial_success"], case)
                self.assertEqual(s["exit_code"], 1, case)

    def test_systematic_guardrail_alert_audit_transient_vs_sustained_vs_fatal(self):
        """Verify every audited alert class: transient grace, sustained stop, escalation, quality classification, and instant fatal stop."""
        decide = phase11_run_6h_trial.operational_stop_decision

        # 1. Self-recovering operational alerts: transient MUST NOT stop, sustained >= limit MUST stop, reset on clear
        for alert, limit in [
            ("L1 lag", 300.0),
            ("queue >=80%", 30.0),
            ("incomplete discovery, no silent removal of existing group", 180.0),
            ("discovery incomplete", 180.0),
            ("core shard missing, retaining previous plan", 180.0),
            ("invalid REST JSON gamma-api.polymarket.com", 180.0),
        ]:
            stop1, gs = decide([alert], stage="RUNNING", grace_since={}, now_mono=100.0)
            self.assertIsNone(stop1, f"{alert} must not stop on first sample")
            stop2, gs = decide([alert], stage="RUNNING", grace_since=gs, now_mono=100.0 + limit - 0.1)
            self.assertIsNone(stop2, f"{alert} must not stop before {limit}s")
            # Clearing resets the timer!
            stop_clr, gs_clr = decide([], stage="RUNNING", grace_since=gs, now_mono=100.0 + limit)
            self.assertIsNone(stop_clr)
            self.assertEqual(gs_clr, {})
            # Continuous persistence >= limit MUST stop!
            stop3, _ = decide([alert], stage="RUNNING", grace_since=gs, now_mono=100.0 + limit)
            self.assertEqual(stop3, "operational_fault:" + alert)

        # 2. expired market in last plan: tracked per-market-ID (<300s ok, >=300s same ID escalates!)
        mkt_a = dict(cid="0xAAA", close_ns=1_000_000)
        stop_e1, gs_e = decide(
            [], stage="RUNNING", grace_since={}, now_mono=200.0,
            data_quality_alerts=["expired market in last plan"],
            expired_markets=[mkt_a],
        )
        self.assertIsNone(stop_e1)
        stop_e2, gs_e = decide(
            [], stage="RUNNING", grace_since=gs_e, now_mono=499.9,
            data_quality_alerts=["expired market in last plan"],
            expired_markets=[mkt_a],
        )
        self.assertIsNone(stop_e2)
        stop_e3, _ = decide(
            [], stage="RUNNING", grace_since=gs_e, now_mono=500.0,
            data_quality_alerts=["expired market in last plan"],
            expired_markets=[mkt_a],
        )
        self.assertEqual(stop_e3, "operational_fault:expired_market_unretired_sustained:0xAAA")

        # 3. Real fatal faults MUST stop IMMEDIATELY (0s grace)
        for fatal in [
            "L1 session mismatch",
            "disk warning",
            "ingress rejection",
            "endpoint blocked",
            "L0 stopped",
            "source halted polymarket",
            "l0 heartbeat stale or clock jump",
            "l1 heartbeat missing or corrupt",
            "quality metrics corrupt",
            "empty market selection",
        ]:
            stop_f, _ = decide([fatal], stage="RUNNING", grace_since={}, now_mono=100.0)
            self.assertEqual(stop_f, "operational_fault:" + fatal, f"{fatal} must stop instantly")

        # 4. Verify monitor.check() classifies rotation gap & invalid scout book as data_quality (preserved in raw alerts, engineering_live_ok=True, strict=False)
        from m2 import monitor as m2_monitor
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "derived").mkdir()
            now = time.time_ns()
            ok = dict(numerator=100, denominator=100, failed=0)
            atomic(
                root / "l0.json",
                dict(
                    utc_ns=now, session="s_q", phase="running", failure=None,
                    selected=8, planned_tokens=16, expired=2, queued=0, queued_bytes=0,
                    alerts=[
                        "rotation gap: unconfirmed target before retiring expired IDs",
                        "invalid scout book",
                    ],
                    stats=dict(received=50, committed=50, rejected=0),
                ),
            )
            atomic(
                root / "derived" / "l1.json",
                dict(
                    utc_ns=now, session="s_q", seq=50, planned_tokens=16,
                    missing_snapshots=0, pending_snapshots=0, polluted=0, resync=[],
                    strict_events=ok, quote_checks=ok,
                    rest_checks=dict(numerator=10, denominator=10, failed=0),
                    grades={}, backlog=dict(queued=0, queued_bytes=0),
                ),
            )
            rep = m2_monitor.check(root, now + 1000)
            self.assertTrue(rep["engineering_live_ok"], rep)
            self.assertEqual(rep["operational_alerts"], [])
            self.assertFalse(rep["STRICT_RESEARCH_READY"])
            for expected_dq in (
                "expired market in last plan",
                "rotation gap: unconfirmed target before retiring expired IDs",
                "invalid scout book",
            ):
                self.assertIn(expected_dq, rep["alerts"])
                self.assertIn(expected_dq, rep["data_quality_alerts"])

        # 5. Verify Runtime.clear_alert() clears active_errors while preserving recent_alerts history
        from m2.service import Runtime
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with Recorder(root / "raw") as rec:
                import asyncio
                rt = Runtime(rec, root, dict(reserve_bytes=30 * GiB), asyncio.Event())
                rt.alert("queue >=80%")
                self.assertIn("queue >=80%", rt.active_errors)
                self.assertIn("queue >=80%", rt.errors)
                rt.clear_alert("queue >=80%")
                self.assertNotIn("queue >=80%", rt.active_errors)
                self.assertIn("queue >=80%", rt.errors)

    def test_per_market_expired_and_per_token_endpoint_recovery(self):
        """P1-1: per-market-ID expired tracking; P1-2: per-token scout & per-endpoint REST JSON recovery."""
        import asyncio
        from m2 import monitor as m2_monitor
        from m2.service import Runtime

        decide = phase11_run_6h_trial.operational_stop_decision

        # --- P1-1: Per-market-ID expired escalation ---
        mkt_a = dict(cid="0xMARKET_A", close_ns=100)
        mkt_b = dict(cid="0xMARKET_B", close_ns=200)

        # Case A: Market A expires for 200s, retires, then Market B expires -> B MUST NOT inherit A's timer!
        s1, gs = decide([], stage="RUNNING", grace_since={}, now_mono=100.0, expired_markets=[mkt_a])
        self.assertIsNone(s1)
        s2, gs = decide([], stage="RUNNING", grace_since=gs, now_mono=300.0, expired_markets=[mkt_a])
        self.assertIsNone(s2)
        # Market A retires, Market B appears at t=310
        s3, gs = decide([], stage="RUNNING", grace_since=gs, now_mono=310.0, expired_markets=[mkt_b])
        self.assertIsNone(s3)
        self.assertNotIn("expired_market:0xMARKET_A", gs)
        self.assertEqual(gs["expired_market:0xMARKET_B"], 310.0)
        # At t=450 (350s since A started, but only 140s for B) -> MUST NOT escalate!
        s4, gs = decide([], stage="RUNNING", grace_since=gs, now_mono=450.0, expired_markets=[mkt_b])
        self.assertIsNone(s4)

        # Case B: Multiple expired markets tracked independently (A starts t=100, B starts t=250)
        _, gs2 = decide([], stage="RUNNING", grace_since={}, now_mono=100.0, expired_markets=[mkt_a])
        _, gs2 = decide([], stage="RUNNING", grace_since=gs2, now_mono=250.0, expired_markets=[mkt_a, mkt_b])
        self.assertEqual(gs2["expired_market:0xMARKET_A"], 100.0)
        self.assertEqual(gs2["expired_market:0xMARKET_B"], 250.0)
        # If A retires at t=390, B is only at 140s -> no escalation at t=400!
        s5, gs2 = decide([], stage="RUNNING", grace_since=gs2, now_mono=390.0, expired_markets=[mkt_b])
        self.assertIsNone(s5)
        s6, gs2 = decide([], stage="RUNNING", grace_since=gs2, now_mono=400.0, expired_markets=[mkt_b])
        self.assertIsNone(s6)
        # B reaches 300s at t=550 -> escalates specifically for 0xMARKET_B!
        s7, _ = decide([], stage="RUNNING", grace_since=gs2, now_mono=550.0, expired_markets=[mkt_b])
        self.assertEqual(s7, "operational_fault:expired_market_unretired_sustained:0xMARKET_B")

        # Case C: Normal rotation across 12 consecutive 5m rollovers (each expired 15s then retired) -> NEVER false-kills!
        gs_rot = {}
        t = 1000.0
        for i in range(12):
            m = dict(cid=f"0xROT_{i}", close_ns=i)
            st, gs_rot = decide([], stage="RUNNING", grace_since=gs_rot, now_mono=t, expired_markets=[m])
            self.assertIsNone(st)
            st, gs_rot = decide([], stage="RUNNING", grace_since=gs_rot, now_mono=t + 15.0, expired_markets=[m])
            self.assertIsNone(st)
            st, gs_rot = decide([], stage="RUNNING", grace_since=gs_rot, now_mono=t + 20.0, expired_markets=[])
            self.assertIsNone(st)
            self.assertEqual(gs_rot, {})
            t += 300.0

        # Case D: Verify Runtime.health() emits expired_markets with cid & close_ns
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with Recorder(root / "raw") as rec:
                rt = Runtime(rec, root, dict(reserve_bytes=30 * GiB), asyncio.Event())
                past_ns = time.time_ns() - 5_000_000_000
                future_ns = time.time_ns() + 600_000_000_000
                rt.members = {
                    "0xEXPIRED_1": dict(close_ns=past_ns, outcomes=["1", "2"]),
                    "0xLIVE_1": dict(close_ns=future_ns, outcomes=["3", "4"]),
                }
                h = rt.health("running")
                self.assertEqual(h["expired"], 1)
                self.assertEqual(h["expired_markets"], [dict(cid="0xEXPIRED_1", close_ns=past_ns)])

        # --- P1-2: Per-token scout recovery & per-endpoint REST JSON recovery ---
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with Recorder(root / "raw") as rec:
                rt = Runtime(rec, root, dict(reserve_bytes=30 * GiB), asyncio.Event())

                # 1. Multi-token scout: T1 & T2 fail; T1 recovers -> MUST NOT clear T2!
                rt.alert("invalid scout book T1")
                rt.alert("invalid scout book T2")
                self.assertIn("invalid scout book T1", rt.active_errors)
                self.assertIn("invalid scout book T2", rt.active_errors)
                rt.clear_alert("invalid scout book T1")
                self.assertNotIn("invalid scout book T1", rt.active_errors)
                self.assertIn("invalid scout book T2", rt.active_errors)
                # Raw history preserves BOTH alerts
                self.assertIn("invalid scout book T1", rt.errors)
                self.assertIn("invalid scout book T2", rt.errors)

                # Verify monitor.check() classifies per-token scout alert as data_quality
                (root / "derived").mkdir(exist_ok=True)
                now = time.time_ns()
                ok = dict(numerator=100, denominator=100, failed=0)
                atomic(
                    root / "l0.json",
                    dict(
                        utc_ns=now, session=rec.session, phase="running", failure=None,
                        selected=8, planned_tokens=16, expired=0, expired_markets=[],
                        queued=0, queued_bytes=0, alerts=sorted(rt.active_errors),
                        stats=dict(received=10, committed=10, rejected=0),
                    ),
                )
                atomic(
                    root / "derived" / "l1.json",
                    dict(
                        utc_ns=now, session=rec.session, seq=10, planned_tokens=16,
                        missing_snapshots=0, pending_snapshots=0, polluted=0, resync=[],
                        strict_events=ok, quote_checks=ok,
                        rest_checks=dict(numerator=10, denominator=10, failed=0),
                        grades={}, backlog=dict(queued=0, queued_bytes=0),
                    ),
                )
                rep = m2_monitor.check(root, now + 1000)
                self.assertTrue(rep["engineering_live_ok"], rep)
                self.assertIn("invalid scout book T2", rep["data_quality_alerts"])
                self.assertFalse(rep["STRICT_RESEARCH_READY"])

                # 2. Multi-endpoint REST JSON on SAME host: /markets/keyset fails, /events/keyset succeeds -> MUST NOT clear /markets/keyset!
                url_a = "https://gamma-api.polymarket.com/markets/keyset?slug=btc-updown-5m"
                url_b = "https://gamma-api.polymarket.com/events/keyset?closed=false&limit=2"

                def _fake_rest(_rec, url, **_kw):
                    if "/markets/keyset" in url:
                        return dict(ok=True, status=200, body=b"{bad json", observed_ns=time.time_ns())
                    return dict(ok=True, status=200, body=b'{"events":[]}', observed_ns=time.time_ns())

                with patch("m2.service.capture_rest_once", side_effect=_fake_rest):
                    res_a = asyncio.run(rt.get(url_a))
                    self.assertIsNone(res_a)
                    self.assertIn("invalid REST JSON gamma-api.polymarket.com/markets/keyset", rt.active_errors)

                    # Another endpoint on the SAME host succeeds -> MUST NOT clear /markets/keyset!
                    res_b = asyncio.run(rt.get(url_b))
                    self.assertIsNotNone(res_b)
                    self.assertIn("invalid REST JSON gamma-api.polymarket.com/markets/keyset", rt.active_errors)

                # Only when /markets/keyset itself returns valid JSON is its alert cleared
                with patch(
                    "m2.service.capture_rest_once",
                    return_value=dict(ok=True, status=200, body=b'{"markets":[]}', observed_ns=time.time_ns()),
                ):
                    res_a2 = asyncio.run(rt.get(url_a))
                    self.assertIsNotNone(res_a2)
                    self.assertNotIn("invalid REST JSON gamma-api.polymarket.com/markets/keyset", rt.active_errors)
                    self.assertIn("invalid REST JSON gamma-api.polymarket.com/markets/keyset", rt.errors)

    def test_mac_and_sony_6h_configs_preserve_30gib_reserve_and_reduce_fsync_amp(self):
        for cfg_name in ("mac-phase11-6h.json", "sony-phase11-6h.json"):
            cfg = json.loads((ROOT / "config" / cfg_name).read_text())
            self.assertGreaterEqual(cfg["reserve_bytes"], 30 * GiB, cfg_name)
            self.assertGreaterEqual(cfg["disk_warning_bytes"], 36 * GiB, cfg_name)
            self.assertGreaterEqual(cfg["batch_seconds"], 1.0, cfg_name)
            self.assertEqual(cfg["trial_duration_seconds"], 21600, cfg_name)
            self.assertGreaterEqual(cfg["queue_records"], 65536, cfg_name)

        # Verify optional catalog paging alert is data_quality (never kills core-16 engineering trial)
        from m2.readiness import classify_alert
        cat, aff_eng, aff_strict, _ = classify_alert(
            "optional catalog paging incomplete, core plan retained",
            l0_phase="running",
        )
        self.assertEqual(cat, "data_quality")
        self.assertFalse(aff_eng)
        self.assertTrue(aff_strict)

    def test_core_discovery_recovery_clears_sticky_discovery_incomplete_despite_optional_paging_failure(self):
        """Regression for Mac 6h R2 5-hour stop:
        A single transient core fetch failure raises 'discovery incomplete'.
        When the next cycle's core fetch succeeds (missing_core == []) while
        optional /events/keyset paging fails, 'discovery incomplete' MUST be
        cleared from active_errors (preserving history in rt.errors) so only
        the data_quality alert 'optional catalog paging incomplete, core plan
        retained' remains active.
        """
        import asyncio
        from unittest.mock import patch
        from m2.recorder import Recorder
        from m2.service import Runtime

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = json.loads((ROOT / "config" / "mac-phase11-6h.json").read_text())
            cfg["reserve_bytes"] = 0
            cfg["disk_warning_bytes"] = 0
            stop = asyncio.Event()

            with Recorder(root / "raw", reserve_bytes=0) as rec:
                rt = Runtime(rec, root, cfg, stop)
                rt.alert("discovery incomplete")
                rt.alert("incomplete discovery, no silent removal of existing group")
                self.assertIn("discovery incomplete", rt.active_errors)

                calls = []

                async def fake_get(url):
                    calls.append(url)
                    if "/markets/keyset" in url:
                        return ({"markets": []}, time.time_ns())
                    # Optional /events/keyset fails (simulating REST_TRUNCATED_BODY)
                    return None

                async def fake_pause(_seconds):
                    stop.set()

                rt.get = fake_get
                rt.pause = fake_pause

                fake_catalog_ok = {
                    "missing_core": [],
                    "selected": [],
                    "scouts": [],
                    "plan": {"plan_id": "test-plan", "groups": [], "members": []},
                }
                with patch("m2.service.catalog", return_value=fake_catalog_ok), patch(
                    "m2.service.roll_core", return_value=None
                ):
                    asyncio.run(rt.discover())

                # Core recovered -> core-discovery operational alerts cleared
                self.assertNotIn("discovery incomplete", rt.active_errors)
                self.assertNotIn(
                    "incomplete discovery, no silent removal of existing group",
                    rt.active_errors,
                )
                # Optional paging failure remains as data_quality alert
                self.assertIn(
                    "optional catalog paging incomplete, core plan retained",
                    rt.active_errors,
                )
                # Historical alerts preserved in rt.errors (never deleted)
                self.assertIn("discovery incomplete", rt.errors)
                self.assertIn(
                    "incomplete discovery, no silent removal of existing group",
                    rt.errors,
                )

    def test_discover_skips_optional_paging_when_core_fetch_fails(self):
        """When core /markets/keyset fails, discover() must NOT waste time fetching
        optional /events/keyset pages (which are discarded anyway) and must retry
        quickly during initial startup (no members yet).
        """
        import asyncio
        from m2.recorder import Recorder
        from m2.service import Runtime

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = json.loads((ROOT / "config" / "mac-phase11-6h.json").read_text())
            cfg["reserve_bytes"] = 0
            cfg["disk_warning_bytes"] = 0
            stop = asyncio.Event()

            with Recorder(root / "raw", reserve_bytes=0) as rec:
                rt = Runtime(rec, root, cfg, stop)
                calls = []
                pauses = []

                async def fake_get(url):
                    calls.append(url)
                    return None

                async def fake_pause(seconds):
                    pauses.append(seconds)
                    stop.set()

                rt.get = fake_get
                rt.pause = fake_pause
                asyncio.run(rt.discover())

                self.assertEqual(len(calls), 1, f"expected only core call, got {calls}")
                self.assertIn("/markets/keyset", calls[0])
                self.assertIn("discovery incomplete", rt.active_errors)
                self.assertEqual(pauses, [2])


if __name__ == "__main__":
    unittest.main()
