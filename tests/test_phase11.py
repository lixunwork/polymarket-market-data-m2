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
                        stats=dict(received=comm, committed=comm, rejected=0),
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
                    hp.write_text(json.dumps(dict(operational_alerts=[], data_quality_alerts=[])))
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
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, queued=0, queued_bytes=0, stats=dict(received=5, committed=5))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, queued=0, queued_bytes=0, stats=dict(received=5, committed=5))))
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
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, queued=0, queued_bytes=0, stats=dict(received=5, committed=5))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, queued=0, queued_bytes=0, stats=dict(received=5, committed=5))))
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
                hp.write_text(json.dumps(dict(operational_alerts=[], data_quality_alerts=["C events observed"])))
                time.sleep(0.3)
                hp.write_text(json.dumps(dict(operational_alerts=["disk warning"], data_quality_alerts=["C events observed"])))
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
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="running", failure=None, queued=0, queued_bytes=0, stats=dict(received=100, committed=100))))
                while not stop: time.sleep(0.05)
                p.write_text(json.dumps(dict(utc_ns=time.time_ns(), session="s", phase="stopped", failure=None, queued=0, queued_bytes=0, stats=dict(received=100, committed=100))))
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
            mon_cmd = _write_stub(w / "mon.py", "import signal, time\ns = False\nsignal.signal(signal.SIGTERM, lambda *_: globals().__setitem__('s', True))\nwhile not s: time.sleep(0.05)\n")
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


if __name__ == "__main__":
    unittest.main()
