"""Phase 10 storage capacity & 14-day budget analyzer from real recorded runs.

Read-only measurement and projection tool. Never modifies disk layout or
purchases hardware/services; outputs structured options awaiting Li's decision.
"""

import argparse
import json
import math
from pathlib import Path
from m2.readiness import GiB


def analyze_run(src: Path):
    """Compute exact per-component hourly growth and multi-horizon storage budget."""
    b = json.loads((src / "budget.json").read_text())
    secs = float(b["measured_seconds"])
    if secs <= 0:
        raise ValueError("measured_seconds must be positive")
    obs = b["observed_allocated"]
    l0_total = int(obs["L0"])
    l1_total = int(obs["L1"])

    manifest_path = src / "raw" / "manifest.sqlite"
    manifest_bytes = manifest_path.stat().st_size if manifest_path.exists() else 0
    l0_segments_bytes = max(0, l0_total - manifest_bytes)
    logs_bytes = sum(p.stat().st_size for p in src.glob("*.log") if p.is_file())
    seg_jsonl = src / "segments.jsonl"
    wal_peak = 0
    if seg_jsonl.exists():
        for line in seg_jsonl.read_text().splitlines():
            if line.strip():
                wal_peak = max(wal_peak, int(json.loads(line).get("wal_bytes", 0)))
        logs_bytes += seg_jsonl.stat().st_size

    reserve = max(30 * GiB, int(b.get("reserve", 30 * GiB)))
    free = int(b["free_at_report"])
    scale_hr = 3600.0 / secs

    per_hour = dict(
        l0_segments_bytes=math.ceil(l0_segments_bytes * scale_hr),
        manifest_bytes=math.ceil(manifest_bytes * scale_hr),
        l1_sqlite_bytes=math.ceil(l1_total * scale_hr),
        logs_and_metrics_bytes=math.ceil(logs_bytes * scale_hr),
    )
    total_per_hour = sum(per_hour.values())

    def project(hours):
        growth = total_per_hour * hours
        required = growth + wal_peak + reserve
        return dict(
            hours=hours,
            growth_bytes=growth,
            growth_gib=round(growth / GiB, 3),
            required_bytes=required,
            required_gib=round(required / GiB, 3),
            shortfall_bytes=max(0, required - free),
            shortfall_gib=round(max(0, required - free) / GiB, 3),
            fits_current_free=required <= free,
        )

    h14 = project(14 * 24)
    h30 = project(30 * 24)
    options = [
        dict(
            id="OPTION_1_DEDICATED_LOCAL_SSD",
            name="Sony Dedicated 500 GB / 1 TB Data SSD (Local)",
            recommended_capacity_gb=500 if h14["required_gib"] < 420 else 1000,
            covers_14d=True,
            covers_30d=h30["required_gib"] < 900,
            pros=[
                "Lowest latency and simplest local fsync durability",
                "Zero network dependency during continuous 14-day capture",
                "Keeps >=30 GiB hard safety reserve with comfortable peak-load headroom",
            ],
            risks=[
                "Requires Muse physical inspection of Sony drive bay/interface/power/thermal",
                "Hardware purchase and installation require explicit Li approval",
            ],
            estimated_cost_tier="Low-Medium (one-time local SSD hardware)",
        ),
        dict(
            id="OPTION_2_VERIFIED_OFFLOAD_ARCHIVE",
            name="Local 110 GiB Buffer + Verified Scheduled Offload to NAS / External USB 3.x",
            recommended_capacity_gb=1000,
            covers_14d=True,
            covers_30d=True,
            pros=[
                "No internal Sony hardware modification required",
                "Immutable committed L0 segments can be copied & SHA256-verified before pruning local hot buffer",
            ],
            risks=[
                "Adds operational complexity: offload must never delete segments before remote SHA256 + manifest audit pass",
                "If offload stalls for >4 days at ~20 GB/day, local 30 GiB hard stop will halt recording",
            ],
            estimated_cost_tier="Low (existing NAS or external USB 3.x drive)",
        ),
        dict(
            id="OPTION_3_BOUNDED_TRIAL_ONLY_NO_14D",
            name="Keep Current 110 GiB Volume for Bounded 6h–48h Engineering Trials Only",
            recommended_capacity_gb=110,
            covers_14d=False,
            covers_30d=False,
            pros=[
                "Zero hardware or architecture changes",
                "6h trial fits cleanly with 0 shortfall and >=30 GiB reserve",
            ],
            risks=[
                f"Cannot support 14-day collection (shortfall {h14['shortfall_gib']} GiB at current rate)",
                "30 GiB hard reserve stops recording around ~4 days under sustained load",
            ],
            estimated_cost_tier="Zero (status quo; defers 14-day decision)",
        ),
    ]

    return dict(
        source=str(src),
        measured_seconds=secs,
        free_bytes=free,
        free_gib=round(free / GiB, 3),
        reserve_bytes=reserve,
        reserve_gib=round(reserve / GiB, 3),
        wal_peak_bytes=wal_peak,
        wal_peak_mib=round(wal_peak / (1024**2), 3),
        per_hour=per_hour,
        total_per_hour_bytes=total_per_hour,
        total_per_hour_gib=round(total_per_hour / GiB, 4),
        total_per_day_gib=round((total_per_hour * 24) / GiB, 3),
        horizons=dict(
            hours_6=project(6),
            hours_24=project(24),
            hours_48=project(48),
            days_14=h14,
            days_30=h30,
        ),
        capacity_options=options,
        decision_pending_li_approval=True,
    )


def main():
    a = argparse.ArgumentParser()
    a.add_argument("run_dir", type=Path)
    args = a.parse_args()
    print(json.dumps(analyze_run(args.run_dir), indent=2))


if __name__ == "__main__":
    main()
