"""Inject only the disk sensor reading. Exercise real admission stop and restart."""

from m2.recorder import Recorder, RecordingStopped
from m2.service import Runtime
from m2.storage import manifest_read
from m2.audit import audit
from pathlib import Path
from unittest.mock import patch
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from contextlib import closing
import asyncio, json


def prove():
    cfg = json.loads(Path("config/sony-phase8.json").read_bytes())
    with TemporaryDirectory() as d:
        root = Path(d)
        raw = root / "raw"
        with Recorder(raw, reserve_bytes=cfg["reserve_bytes"]) as r:
            service = Runtime(r, root, cfg, asyncio.Event())
            free = cfg["reserve_bytes"] + 128 * 1024**2 - 1
            with patch(
                "m2.service.shutil.disk_usage", return_value=SimpleNamespace(free=free)
            ):
                service.health("running")
            try:
                r.receive("m2_control", "probe", "local", b"{}")
            except RecordingStopped:
                pass
            else:
                raise AssertionError("unsafe admission")
        with Recorder(raw, reserve_bytes=cfg["reserve_bytes"]) as fresh:
            fresh.receive("m2_control", "probe", "local", b"{}")
        with closing(manifest_read(raw)) as db:
            status = [
                list(x)
                for x in db.execute("select state,reason from sessions order by rowid")
            ]
        check = audit(raw, full_verify=True)
        if (
            status != [["FAILED", "disk safety reserve"], ["CLOSED", None]]
            or check["hash_checks"]["matched"] != 1
        ):
            raise AssertionError(status)
        return dict(
            sensor="simulated",
            states=status,
            free=free,
            reserve=cfg["reserve_bytes"],
            verified=check["hash_checks"],
            rejected_after_stop=True,
        )


if __name__ == "__main__":
    print(json.dumps(prove()))
