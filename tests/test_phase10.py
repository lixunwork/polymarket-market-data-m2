import contextlib
import gzip
import io
import json
import shutil
import tempfile
import time
import unittest
from collections import namedtuple
from pathlib import Path
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from m2.monitor import check
from m2.processor import process
from m2.readiness import (
    GiB,
    classify_alert,
    coverage,
    evaluate_alert_semantics,
    evaluate_core16_quality,
    evaluate_source_integrity,
)
from m2.recorder import Recorder
from m2.service import atomic
import phase8_review
import phase10_storage_budget
import test_phase7 as fixture


class Phase10(unittest.TestCase):
    def setUp(self):
        self.f = fixture.Phase7()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    # P0-2: Clean stop lifecycle events ("L0 stopping", "L0 stopped", post-stop plan diff)
    # must NOT falsely fail all_alerts_clear, while real faults & quality alerts MUST fail it.
    def test_p0_2_clean_stop_lifecycle_alerts_do_not_fail_strict_alerts_gate(self):
        t0 = time.time_ns()
        l0 = dict(
            utc_ns=t0 + 25_000_000_000,
            stopping_since_ns=t0 + 22_000_000_000,
            session="s1",
            phase="stopped",
            failure=None,
        )
        logs = [
            dict(
                utc_ns=t0 + 10_000_000_000,
                l0_phase="running",
                l0_committed=100,
                l1_seq=100,
                alerts=[],
            ),
            dict(
                utc_ns=t0 + 23_000_000_000,
                l0_phase="stopping",
                l0_committed=120,
                l1_seq=120,
                alerts=["L0 stopping"],
            ),
            dict(
                utc_ns=t0 + 26_000_000_000,
                l0_phase="stopped",
                l0_committed=125,
                l1_seq=125,
                alerts=["L0 stopped", "planned tokens without confirmed snapshots"],
            ),
        ]
        sem = evaluate_alert_semantics(logs, l0, clean_stop=True)
        # Raw alerts are preserved verbatim (never deleted/filtered)
        self.assertEqual(sem["raw_alert_counts"]["L0 stopping"], 1)
        self.assertEqual(sem["raw_alert_counts"]["L0 stopped"], 1)
        self.assertEqual(
            sem["raw_alert_counts"]["planned tokens without confirmed snapshots"], 1
        )
        self.assertEqual(sem["operational_faults"], {})
        self.assertEqual(sem["data_quality_alerts"], {})
        self.assertTrue(sem["operational_alerts_clear"])
        self.assertTrue(sem["data_quality_alerts_clear"])
        self.assertTrue(sem["all_alerts_clear"])
        self.assertEqual(len(sem["alert_ledger"]), 3)
        self.assertTrue(all(x["category"] == "lifecycle" for x in sem["alert_ledger"]))

    def test_p0_2_abnormal_stop_and_runtime_faults_still_fail_gates(self):
        t0 = time.time_ns()
        # Case A: Abnormal stop (failure set) -> L0 stopped is operational_fault
        l0_bad = dict(utc_ns=t0 + 25_000_000_000, phase="stopped", failure="disk safety reserve")
        logs_bad = [
            dict(
                utc_ns=t0 + 26_000_000_000,
                l0_phase="stopped",
                l0_committed=10,
                l1_seq=10,
                alerts=["L0 stopped"],
            )
        ]
        sem_bad = evaluate_alert_semantics(logs_bad, l0_bad, clean_stop=False)
        self.assertIn("L0 stopped", sem_bad["operational_faults"])
        self.assertFalse(sem_bad["operational_alerts_clear"])
        self.assertFalse(sem_bad["all_alerts_clear"])

        # Case B: Runtime operational fault during active phase -> fails
        l0_ok = dict(utc_ns=t0 + 25_000_000_000, phase="stopped", failure=None)
        logs_fault = [
            dict(
                utc_ns=t0 + 10_000_000_000,
                l0_phase="running",
                l0_committed=50000,
                l1_seq=1000,
                alerts=["L1 lag or session mismatch", "disk warning"],
            ),
            dict(
                utc_ns=t0 + 26_000_000_000,
                l0_phase="stopped",
                l0_committed=50000,
                l1_seq=50000,
                alerts=["L0 stopped"],
            ),
        ]
        sem_fault = evaluate_alert_semantics(logs_fault, l0_ok, clean_stop=True)
        self.assertIn("L1 lag or session mismatch", sem_fault["operational_faults"])
        self.assertIn("disk warning", sem_fault["operational_faults"])
        self.assertFalse(sem_fault["operational_alerts_clear"])
        self.assertFalse(sem_fault["all_alerts_clear"])

        # Case C: Active data quality alert (e.g. C events) -> fails all_alerts_clear
        logs_dq = [
            dict(
                utc_ns=t0 + 10_000_000_000,
                l0_phase="running",
                l0_committed=100,
                l1_seq=100,
                alerts=["C events observed", "planned tokens without confirmed snapshots"],
            ),
            dict(
                utc_ns=t0 + 26_000_000_000,
                l0_phase="stopped",
                l0_committed=100,
                l1_seq=100,
                alerts=["L0 stopped"],
            ),
        ]
        sem_dq = evaluate_alert_semantics(logs_dq, l0_ok, clean_stop=True)
        self.assertTrue(sem_dq["operational_alerts_clear"])
        self.assertFalse(sem_dq["data_quality_alerts_clear"])
        self.assertFalse(sem_dq["all_alerts_clear"])
        self.assertIn("C events observed", sem_dq["data_quality_alerts"])
        self.assertIn(
            "planned tokens without confirmed snapshots", sem_dq["data_quality_alerts"]
        )

    def test_p0_2_monitor_check_emits_structured_alert_classification(self):
        d = self.f.root
        t = time.time_ns()
        self.f.out.mkdir(exist_ok=True)
        ok = dict(numerator=100, denominator=100)

        # 1. Clean stopping (< 15s, no failure) -> lifecycle_alerts=["L0 stopping"], engineering_live_ok=True
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                stopping_since_ns=t - 2_000_000_000,
                session="s",
                stats={"committed": 100},
                selected=8,
                planned_tokens=16,
                phase="stopping",
                failure=None,
            ),
        )
        atomic(
            self.f.out / "l1.json",
            dict(
                utc_ns=t,
                session="s",
                planned_tokens=16,
                seq=100,
                strict_events=ok,
                quote_checks=ok,
                rest_checks=ok,
            ),
        )
        r_stopping = check(d, t)
        self.assertIn("L0 stopping", r_stopping["alerts"])
        self.assertEqual(r_stopping["lifecycle_alerts"], ["L0 stopping"])
        self.assertEqual(r_stopping["operational_alerts"], [])
        self.assertEqual(r_stopping["data_quality_alerts"], [])
        self.assertTrue(r_stopping["engineering_live_ok"])
        self.assertFalse(r_stopping["STRICT_RESEARCH_READY"])

        # 2. Clean stopped + L1 synced + post-stop planned token diff -> both lifecycle, engineering_live_ok=True
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                session="s",
                stats={"committed": 100},
                selected=8,
                planned_tokens=16,
                phase="stopped",
                failure=None,
            ),
        )
        atomic(
            self.f.out / "l1.json",
            dict(
                utc_ns=t,
                session="s",
                planned_tokens=0,
                seq=100,
                strict_events=ok,
                quote_checks=ok,
                rest_checks=ok,
            ),
        )
        r_stopped = check(d, t)
        self.assertIn("L0 stopped", r_stopped["alerts"])
        self.assertIn("planned tokens without confirmed snapshots", r_stopped["alerts"])
        self.assertEqual(
            set(r_stopped["lifecycle_alerts"]),
            {"L0 stopped", "planned tokens without confirmed snapshots"},
        )
        self.assertEqual(r_stopped["operational_alerts"], [])
        self.assertEqual(r_stopped["data_quality_alerts"], [])
        self.assertTrue(r_stopped["engineering_live_ok"])
        self.assertFalse(r_stopped["STRICT_RESEARCH_READY"])

        # 3. Clean stopped BUT L1 NOT caught up (seq=80 < committed=100) -> operational_fault, engineering_live_ok=False
        atomic(
            self.f.out / "l1.json",
            dict(
                utc_ns=t,
                session="s",
                planned_tokens=0,
                seq=80,
                strict_events=ok,
                quote_checks=ok,
                rest_checks=ok,
            ),
        )
        r_unsynced = check(d, t)
        self.assertIn("L0 stopped", r_unsynced["alerts"])
        self.assertIn("L0 stopped", r_unsynced["operational_alerts"])
        self.assertEqual(r_unsynced["lifecycle_alerts"], [])
        self.assertIn(
            "planned tokens without confirmed snapshots",
            r_unsynced["data_quality_alerts"],
        )
        self.assertFalse(r_unsynced["engineering_live_ok"])

        # 4. Abnormal stop (failure set) -> operational_fault, engineering_live_ok=False
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                session="s",
                stats={"committed": 100},
                selected=8,
                planned_tokens=16,
                phase="stopped",
                failure="disk safety reserve",
            ),
        )
        atomic(
            self.f.out / "l1.json",
            dict(
                utc_ns=t,
                session="s",
                planned_tokens=16,
                seq=100,
                strict_events=ok,
                quote_checks=ok,
                rest_checks=ok,
            ),
        )
        r_abn = check(d, t)
        self.assertIn("L0 stopped", r_abn["alerts"])
        self.assertIn("L0 stopped", r_abn["operational_alerts"])
        self.assertEqual(r_abn["lifecycle_alerts"], [])
        self.assertFalse(r_abn["engineering_live_ok"])

        # 5. Active runtime disk warning -> operational_fault, engineering_live_ok=False
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                session="s",
                stats={"committed": 100},
                selected=8,
                planned_tokens=16,
                phase="running",
                failure=None,
            ),
        )
        Usage = namedtuple("usage", ["total", "used", "free"])
        with patch("m2.monitor.shutil.disk_usage", return_value=Usage(100 * GiB, 70 * GiB, 30 * GiB)):
            r_disk = check(d, t)
        self.assertIn("disk warning", r_disk["alerts"])
        self.assertIn("disk warning", r_disk["operational_alerts"])
        self.assertFalse(r_disk["engineering_live_ok"])

        # 6. Active runtime L1 backlog (> 20,000) -> operational_fault, engineering_live_ok=False
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                session="s",
                stats={"committed": 50000},
                selected=8,
                planned_tokens=16,
                phase="running",
                failure=None,
            ),
        )
        atomic(
            self.f.out / "l1.json",
            dict(
                utc_ns=t,
                session="s",
                planned_tokens=16,
                seq=1000,
                strict_events=ok,
                quote_checks=ok,
                rest_checks=ok,
            ),
        )
        r_lag = check(d, t)
        self.assertIn("L1 lag or session mismatch", r_lag["alerts"])
        self.assertIn("L1 lag or session mismatch", r_lag["operational_alerts"])
        self.assertFalse(r_lag["engineering_live_ok"])

        # 7. Active C-grade data quality alert -> data_quality_alerts only, engineering_live_ok=True, STRICT_RESEARCH_READY=False
        atomic(
            d / "l0.json",
            dict(
                utc_ns=t,
                session="s",
                stats={"committed": 100},
                selected=8,
                planned_tokens=16,
                phase="running",
                failure=None,
            ),
        )
        atomic(
            self.f.out / "l1.json",
            dict(
                utc_ns=t,
                session="s",
                planned_tokens=16,
                seq=100,
                strict_events=ok,
                quote_checks=ok,
                rest_checks=ok,
                grades={"polymarket.C": 5},
            ),
        )
        r_c = check(d, t)
        self.assertIn("C events observed", r_c["alerts"])
        self.assertEqual(r_c["data_quality_alerts"], ["C events observed"])
        self.assertEqual(r_c["operational_alerts"], [])
        self.assertEqual(r_c["lifecycle_alerts"], [])
        self.assertTrue(r_c["engineering_live_ok"])
        self.assertFalse(r_c["STRICT_RESEARCH_READY"])
        self.assertFalse(r_c["strict_release"])

    # P0-3: Local persistence integrity NEVER proves upstream source integrity
    def test_p0_3_local_persistence_separated_from_upstream_source_integrity(self):
        l0 = dict(stats=dict(received=546957, committed=546957, rejected=0))
        summary = dict(
            records=546957,
            segments=1099,
            unresolved=[],
            grades=dict(disconnects=2),
        )
        audit = dict(
            issues=[],
            hash_checks=dict(matched=1099, failed=0, unchecked=0),
            manifest_committed=1099,
            sessions=[dict(state="CLOSED", upstream_complete_proven=False)],
        )
        rest_checks = dict(numerator=85, denominator=168, failed=0, unchecked=83)
        rep = evaluate_source_integrity(audit, l0, summary, rest_checks)
        self.assertTrue(rep["LOCAL_DOES_NOT_PROVE_UPSTREAM"])
        self.assertTrue(rep["local_persistence_integrity"]["passed"])
        self.assertEqual(rep["local_persistence_integrity"]["status"], "PASSED")
        self.assertFalse(rep["upstream_source_integrity"]["passed"])
        self.assertEqual(rep["upstream_source_integrity"]["status"], "BLOCKED")
        self.assertGreaterEqual(len(rep["upstream_source_integrity"]["missing_evidence"]), 3)
        self.assertFalse(rep["STRICT_SOURCE_INTEGRITY_PASSED"])

    # P0-4: Core 16 quality report preserves per-token & per-epoch stats and marks THRESHOLD_UNDEFINED
    def test_p0_4_core16_quality_report_preserves_epochs_tokens_and_threshold_undefined(self):
        self.f.record(32, concurrent=True)
        g = self.f.focus()
        sel = coverage([g])
        rep = evaluate_core16_quality(sel)
        self.assertTrue(rep["engineering_core_passed"])
        self.assertFalse(rep["strict_research_coverage_passed"])
        self.assertEqual(rep["RESEARCH_COVERAGE_THRESHOLD_STATUS"], "THRESHOLD_UNDEFINED")
        self.assertEqual(len(rep["epochs"]), 1)
        self.assertEqual(len(rep["epochs"][0]["token_B_s"]), 16)
        self.assertGreater(rep["epochs"][0]["longest_continuous_B_s"], 0)

    # End-to-end production assess() integration for P0-2 + P0-3 + P0-4
    def test_phase8_review_assess_clean_stop_passes_all_alerts_clear_but_blocks_upstream(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            src = w / "src"
            dest = w / "dest"
            src.mkdir()
            dest.mkdir()
            raw = src / "raw"
            raw.mkdir()
            (raw / "segments").mkdir()
            with Recorder(raw) as rec:
                rec.receive("polymarket", "ws_message", "c1", b"PONG")
            process(raw, w / "online_derived", compact=True)
            shutil.copy2(w / "online_derived" / "l1.sqlite", src / "online.sqlite")
            t0 = time.time_ns()
            atomic(
                src / "l0.json",
                dict(
                    utc_ns=t0 + 25_000_000_000,
                    stopping_since_ns=t0 + 22_000_000_000,
                    session="s1",
                    phase="stopped",
                    failure=None,
                    alerts=[],
                    blocked=[],
                    queued=0,
                    queued_bytes=0,
                    stats=dict(received=1, committed=1, admitted=1, rejected=0),
                ),
            )
            atomic(
                src / "online-l1.json",
                dict(
                    session="s1",
                    seq=1,
                    strict_events=dict(numerator=1, denominator=1, ratio=1.0),
                    quote_checks=dict(numerator=1, denominator=1, ratio=1.0),
                    rest_checks=dict(numerator=44, denominator=76, failed=0, unchecked=32, ratio=44 / 76),
                ),
            )
            atomic(
                src / "isolation.json",
                dict(
                    unique_l1_rows=1,
                    timed_ws_during_l1_stop=1,
                    before=0,
                    after=1,
                    exit=-9,
                    l0_exit=0,
                    clean_exit=0,
                    stop_start_mono=10_000_000_000,
                    stop_end_mono=12_000_000_000,
                    catchup_seconds=0.1,
                    l0_stats=dict(
                        stats=dict(received=1, committed=1, admitted=1, rejected=0),
                        duration_s=10.0,
                    ),
                ),
            )
            atomic(
                src / "export-audit.json",
                dict(
                    issues=[],
                    hash_checks=dict(matched=1, failed=0, unchecked=0),
                    manifest_committed=1,
                    sessions=[dict(state="CLOSED", upstream_complete_proven=False)],
                ),
            )
            atomic(
                src / "budget.json",
                dict(
                    observed_allocated=dict(L0=1024, L1=1024),
                    reserve=30 * GiB,
                    free_at_report=100 * GiB,
                    measured_seconds=10.0,
                ),
            )
            seg_rows = [
                dict(
                    worker=0, mono=1_000_000_000, n=1, total_ns=1_000_000,
                    queued=0, queued_bytes=0, queued_logical_bytes=0, oldest_wait_ns=0,
                    seq=1, wal_bytes=4096, db_bytes=4096,
                ),
                dict(
                    worker=0, mono=20_000_000_000, n=1, total_ns=1_000_000,
                    queued=0, queued_bytes=0, queued_logical_bytes=0, oldest_wait_ns=0,
                    seq=1, wal_bytes=4096, db_bytes=4096,
                ),
            ]
            (src / "segments.jsonl").write_text("\n".join(json.dumps(r) for r in seg_rows) + "\n")
            logs = [
                dict(utc_ns=t0 + 10_000_000_000, session="s1", l0_phase="running", alerts=[], operational_alerts=[], engineering_live_ok=True, ok=True, l0_committed=1, l1_seq=1),
                dict(utc_ns=t0 + 20_000_000_000, session="s1", l0_phase="running", alerts=[], operational_alerts=[], engineering_live_ok=True, ok=True, l0_committed=1, l1_seq=1),
                dict(utc_ns=t0 + 23_000_000_000, session="s1", l0_phase="stopping", alerts=["L0 stopping"], operational_alerts=["L0 stopping"], engineering_live_ok=False, ok=False, l0_committed=1, l1_seq=1),
                dict(utc_ns=t0 + 26_000_000_000, session="s1", l0_phase="stopped", alerts=["L0 stopped"], operational_alerts=["L0 stopped"], engineering_live_ok=False, ok=False, l0_committed=1, l1_seq=1),
            ]
            (src / "monitor.log").write_text("\n".join("INFO M2 HEALTH " + json.dumps(x) for x in logs) + "\n")
            with gzip.open(src / "online-frames.csv.gz", "wt") as gz:
                gz.write("seq,record_seq,source,stream_type,recv_mono_ns,fsync_mono_ns,apply_mono_ns,timing_mode\n1,1,polymarket,ws_message,1000000000,1001000000,1002000000,online\n")
            (dest / "markets.csv").write_text("cid,slug,pool,frames,ws_bytes,zstd1_bytes,zstd3_bytes\nc1,btc-updown-5m-1,A,1,100,50,45\n")
            guard = w / "guard.json"
            atomic(guard, dict(reserve=30 * GiB, states=[["FAILED", "disk safety reserve"], ["CLOSED", None]], rejected_after_stop=True, verified=dict(matched=1, failed=0, unchecked=0)))
            tests_log = w / "tests.log"
            tests_log.write_text("test_ws_transport_limit_and_real_reconnect (test_phase_next.Regression.test_ws_transport_limit_and_real_reconnect) ... ok\nOK\n")
            tokens = {str(1000 + i): dict(slug=f"m{i // 2}", observed_B_ns=10_000_000_000, subscriptions=[dict(conn="c1", request_mono=0, snapshot_mono=1_000_000, stop=20_000_000_000)]) for i in range(16)}
            groups = [dict(start_ns=0, end_ns=10_000_000_000, planned_ns=10_000_000_000, joint_B_ns=10_000_000_000, joint_A_ns=0, max_gap_ns=0, split_ns=0, lost_token_ns={}, tokens=tokens, timeline=[dict(start=0, end=10_000_000_000, missing=[], loss={})])]
            summary = dict(records=1, unresolved=[], segments=1, grades=dict(C=0))
            with contextlib.redirect_stdout(io.StringIO()):
                res = phase8_review.assess(src, dest, summary, groups, guard, tests_log)
            # Clean stop no longer falsely fails all_alerts_clear!
            self.assertTrue(res["gates"]["strict_checks"]["all_alerts_clear"])
            self.assertNotIn("all_alerts_clear", res["gates"]["research_blockers"])
            # Upstream source integrity remains BLOCKED even though local persistence passed!
            self.assertTrue(res["source_integrity_report"]["local_persistence_integrity"]["passed"])
            self.assertFalse(res["source_integrity_report"]["upstream_source_integrity"]["passed"])
            self.assertFalse(res["gates"]["strict_checks"]["source_integrity"])
            self.assertIn("source_integrity", res["gates"]["research_blockers"])
            # Full depth remains blocked (THRESHOLD_UNDEFINED)
            self.assertFalse(res["gates"]["strict_checks"]["full_depth"])
            self.assertFalse(res["gates"]["STRICT_RESEARCH_READY"])

    # P2: Storage capacity analyzer computes exact hourly & 14-day projections + 3 options
    def test_p2_storage_budget_analyzer_hourly_and_14d_options(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp)
            (src / "raw").mkdir()
            (src / "raw" / "manifest.sqlite").write_bytes(b"x" * 1000)
            (src / "monitor.log").write_bytes(b"y" * 500)
            (src / "segments.jsonl").write_text(json.dumps(dict(wal_bytes=4 * 1024**2)) + "\n")
            atomic(
                src / "budget.json",
                dict(
                    observed_allocated=dict(L0=80 * 1024**2, L1=14 * 1024**2),
                    reserve=30 * GiB,
                    free_at_report=110 * GiB,
                    measured_seconds=392.0,
                ),
            )
            rep = phase10_storage_budget.analyze_run(src)
            self.assertTrue(rep["horizons"]["hours_6"]["fits_current_free"])
            self.assertTrue(rep["horizons"]["hours_24"]["fits_current_free"])
            self.assertIn("hours_48", rep["horizons"])
            h48 = rep["horizons"]["hours_48"]
            self.assertEqual(h48["hours"], 48)
            self.assertEqual(h48["growth_bytes"], rep["total_per_hour_bytes"] * 48)
            self.assertEqual(
                h48["required_bytes"],
                h48["growth_bytes"] + rep["wal_peak_bytes"] + rep["reserve_bytes"],
            )
            self.assertTrue(h48["fits_current_free"])
            self.assertEqual(h48["shortfall_bytes"], 0)
            self.assertFalse(rep["horizons"]["days_14"]["fits_current_free"])
            self.assertGreater(rep["horizons"]["days_14"]["shortfall_gib"], 150)
            self.assertEqual(len(rep["capacity_options"]), 3)
            self.assertTrue(rep["decision_pending_li_approval"])


if __name__ == "__main__":
    unittest.main()
