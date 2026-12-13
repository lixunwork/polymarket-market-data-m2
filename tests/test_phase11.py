import json
import socket
import sys
import tempfile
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


class Phase11(unittest.TestCase):
    def test_preflight_pass_and_fail_closed_gates(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            target = w / "new_trial_run"
            cfg_path = ROOT / "config" / "sony-phase11-6h.json"

            # 1. Clean offline preflight passes all 15 checks
            res = phase11_preflight.run_preflight(
                repo_root=ROOT,
                config_path=cfg_path,
                target_run_dir=target,
                expected_host=socket.gethostname(),
                skip_network=True,
                skip_git_clean=True,
            )
            self.assertEqual(res["total_checks"], 15)
            self.assertTrue(res["PREFLIGHT_PASSED"], res["critical_failures"])
            self.assertFalse(res["authorized_to_launch"])

            # 2. Wrong host fails closed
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

            # 3. Existing target run dir fails closed (no overwrite!)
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

            # 4. Low disk (< 36 GiB) fails closed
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

            # 5. Config with reserve < 30 GiB fails closed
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

    def test_monitor_per_minute_sampling_and_hourly_aggregation(self):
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
                        rest_checks=dict(numerator=10, denominator=12, failed=0, unchecked=2),
                    ),
                )
                s = phase11_monitor.sample_once(run_dir, now, prev)
                samples.append(s)
                prev = s

            self.assertEqual(samples[1]["l0_rps"], 1150.0)
            self.assertEqual(samples[1]["core16_confirmed_tokens"], 16)
            self.assertTrue(samples[3]["engineering_live_ok"])
            self.assertIn("L0 stopped", samples[3]["lifecycle_alerts"])

            hourly = phase11_monitor.aggregate_hourly(samples)
            self.assertEqual(len(hourly), 2)
            self.assertEqual(hourly[0]["hour_index"], 1)
            self.assertEqual(hourly[0]["l0_received_delta"], 70000)
            self.assertEqual(hourly[1]["hour_index"], 2)
            self.assertEqual(hourly[1]["l0_received_delta"], 190000)
            self.assertEqual(hourly[1]["ws_disconnects_delta"], 1)

            # Verify run_monitor writes raw JSONL + independent hourly files
            out_samples = phase11_monitor.run_monitor(
                run_dir, out_dir, interval_s=0.01, max_samples=1
            )
            self.assertEqual(len(out_samples), 1)
            self.assertTrue((out_dir / "minute_metrics.jsonl").exists())
            self.assertTrue((out_dir / "hourly_summary_H1.json").exists())

    def test_runner_fail_closed_launch_gate(self):
        pf_ok = dict(PREFLIGHT_PASSED=True, critical_failures=[])
        pf_bad = dict(PREFLIGHT_PASSED=False, critical_failures=["disk_free_space"])

        # Missing Li approval token -> blocked
        g1 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_ok, li_approval_token=None, duration_seconds=21600
        )
        self.assertFalse(g1["allowed"])
        self.assertIn("missing_explicit_li_approval_token", g1["reasons"])

        # Failed preflight -> blocked even with token
        g2 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_bad,
            li_approval_token="LI-APPROVED-20261213",
            duration_seconds=21600,
        )
        self.assertFalse(g2["allowed"])

        # 14-day duration (> 21600s) -> blocked!
        g3 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_ok,
            li_approval_token="LI-APPROVED-20261213",
            duration_seconds=14 * 86400,
        )
        self.assertFalse(g3["allowed"])

        # Valid preflight + token + <= 6h -> allowed
        g4 = phase11_run_6h_trial.validate_launch_gate(
            preflight_result=pf_ok,
            li_approval_token="LI-APPROVED-20261213",
            duration_seconds=21600,
        )
        self.assertTrue(g4["allowed"])

    def test_six_hour_audit_outputs_all_12_dimensions_and_blocks_strict_research(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            exp = w / "export"
            rep = w / "report"
            out = w / "audit_out"
            (exp / "raw").mkdir(parents=True)
            rep.mkdir()

            with Recorder(exp / "raw") as rec:
                rec.receive("polymarket", "ws_message", "c1", b"PONG")

            atomic(
                exp / "l0.json",
                dict(
                    session="s11",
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
                    session="s11",
                    seq=1,
                    rest_checks=dict(numerator=44, denominator=76, failed=0, unchecked=32),
                ),
            )
            atomic(
                rep / "summary.json",
                dict(records=1, segments=1, unresolved=[], grades=dict(B=1, C=0, disconnects=0)),
            )
            atomic(
                rep / "controls.json",
                dict(events=[dict(kind="connection_open", conn="c1", mono=100)]),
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
                    health_samples=[],
                ),
            )
            res = phase11_audit_6h.audit_stopped_trial(exp, rep, out, full_verify=True)
            self.assertEqual(res["local_persistence_integrity"]["status"], "PASSED")
            self.assertEqual(res["upstream_source_integrity"]["status"], "BLOCKED")
            self.assertEqual(res["segment_sha256_verification"]["matched"], 1)
            self.assertFalse(res["STRICT_RESEARCH_READY"])
            self.assertEqual(len(res["hourly_persistence"]), 1)
            self.assertTrue((out / "six_hour_audit.json").exists())
            self.assertTrue((out / "SIX_HOUR_AUDIT_REPORT.md").exists())


if __name__ == "__main__":
    unittest.main()
