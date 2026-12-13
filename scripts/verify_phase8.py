"""No network. Rebuild the new delivery and optionally all nine historical runs."""

import argparse, tempfile, subprocess, sys
from p8_summary import totals
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from verify_delivery import verify_files, require
from verify_phase5 import previous
from phase8_review import evaluate
from m2.focus import load
from m2.readiness import coverage

P7 = "16c4516cbf79fd65fac44937d663bfdb64525cd1060ee3ff5cc9d6d8beb1cb70"


def main():
    a = argparse.ArgumentParser()
    a.add_argument("root", type=Path)
    a.add_argument("--all-history", action="store_true")
    args = a.parse_args()
    root = args.root.resolve()
    verify_files(root)
    with tempfile.TemporaryDirectory() as tmp:
        w = Path(tmp)
        previous(root / "baseline.zip", P7, w / "seven")
        old = w / "seven" / "reports" / "ninth"
        for f in old.iterdir():
            require(
                f.read_bytes() == (root / "reports/ninth" / f.name).read_bytes(), f.name
            )
        require(
            coverage(load(old / "focus16.json"))
            == load(root / "reports/ninth_extended.json"),
            "old coverage",
        )
        if args.all_history:
            subprocess.run(
                [sys.executable, "scripts/verify_phase7.py", str(w / "seven")],
                check=True,
            )
        e = root / "evidence"

        def compare(name):
            target = w / name
            tests = "regression.log" if name == "tenth" else "final-tests.log"
            evaluate(e / name, target, e / "guard.json", e / tests)
            expected = root / "reports" / name
            require(
                {f.name for f in target.iterdir()}
                == {f.name for f in expected.iterdir()},
                "report files",
            )
            for f in target.iterdir():
                if f.name == "assessment.json":
                    a, b = load(f), load(expected / f.name)
                    for d in (a, b):
                        for k in ("zstd1_cpu_ns", "zstd3_cpu_ns"):
                            d["compression"].pop(k)
                    require(a == b, "assessment")
                else:
                    require(f.read_bytes() == (expected / f.name).read_bytes(), f.name)

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(compare, ["tenth", "eleventh"]))
        require(
            totals(root) == load(root / "reports/combined.json"), "cross-run totals"
        )
        print(
            "Phase 8 online ledger, recovery, replay, coverage, metrics and gates verified. No approval."
        )


if __name__ == "__main__":
    main()
