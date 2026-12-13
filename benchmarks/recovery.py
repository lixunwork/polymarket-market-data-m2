"""SIGKILL production writer at durable boundaries. A crash can always lose an unknown tail."""

import json, signal, subprocess, sys, time, os
from pathlib import Path
from m2.recorder import Recorder
from m2.storage import Store
from m2.audit import audit


def child(root, codec, point):
    def hook(phase):
        if phase == point:
            os.kill(os.getpid(), signal.SIGKILL)

    with Recorder(root, reserve_bytes=30_000_000_000, codec=codec, hook=hook) as rec:
        rec.receive(
            "engineering",
            "ws_message",
            "synthetic",
            b"bounded synthetic recovery probe",
            is_ws=True,
        )


def test(base):
    base.mkdir()
    runs = []
    for codec in ("zstd1", "zstd3"):
        for phase in (
            "after_first_write",
            "after_file_fsync",
            "before_prepare_commit",
            "after_prepare",
            "after_rename",
            "after_commit",
        ):
            root = base / codec / phase
            r = subprocess.run(
                [sys.executable, __file__, str(root), codec, phase], timeout=15
            )
            assert r.returncode == -9
            t = time.monotonic()
            with Store(root, reserve_bytes=30_000_000_000):
                pass
            elapsed = time.monotonic() - t
            a = audit(root, full_verify=True)
            runs.append(
                dict(
                    codec=codec,
                    phase=phase,
                    seconds=elapsed,
                    exit=r.returncode,
                    verified=a["hash_checks"]["matched"],
                    accounted_unindexed=len(a["unindexed_artifacts"]),
                    unresolved=len(a["unresolved_unindexed_artifacts"]),
                    tail_unknown=a["sessions"][0]["crash_tail_unknown"],
                )
            )
    print(json.dumps(runs, indent=2))
    assert all(
        r["tail_unknown"]
        and not r["unresolved"]
        and r["seconds"] < 60
        and r["verified"]
        == int(r["phase"] in ("after_prepare", "after_rename", "after_commit"))
        for r in runs
    )


if __name__ == "__main__":
    if len(sys.argv) == 4:
        child(*sys.argv[1:])
    else:
        test(Path(sys.argv[1]))
