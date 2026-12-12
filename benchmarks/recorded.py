"""Compare actual received public WS bytes in identical order with bounded producer pacing."""

import sys, json, time, random, hashlib
from pathlib import Path
from contextlib import closing
from m2.storage import Store, manifest_read, read_records, replay
from m2.recorder import Recorder
from m2.audit import audit
from m2.service import resources


def run(raw, root, codec):
    if root.exists():
        raise FileExistsError(root)
    data = [
        (h["source"], h["connection_id"], b)
        for h, b in replay(raw, mode="exploratory")
        if h["stream_type"] == "ws_message"
    ]
    expected = [hashlib.sha256(b).digest() for _, _, b in data]
    if not expected:
        raise ValueError("no recorded WS data")
    cpu = time.process_time()
    t = time.monotonic()
    wait = 0
    with Recorder(root, codec=codec, reserve_bytes=30_000_000_000) as rec:
        for src, conn, b in data:
            while (
                rec.q.qsize() >= 2500 or rec.pending_bytes >= 32 * 1024**2
            ) and not rec.stop.is_set():
                wait += 1
                time.sleep(0.001)
            rec.receive(src, "ws_message", conn, b, is_ws=True)
    seconds = time.monotonic() - t
    cpu = time.process_time() - cpu
    stats = rec.close()
    with closing(manifest_read(root)) as db:
        rows = list(db.execute("SELECT * FROM segments ORDER BY rowid"))
    before = time.monotonic()
    actual = [hashlib.sha256(b).digest() for _, b in replay(root)]
    replay_s = time.monotonic() - before
    mismatch = abs(len(actual) - len(expected)) + sum(
        a != b for a, b in zip(actual, expected)
    )
    picks = random.Random(81).sample(rows, min(30, len(rows)))
    starts = []
    for row in picks:
        path = root / "segments" / row["filename"]
        start = time.monotonic_ns()
        Store.validate(path, row)
        first = next(read_records(path))
        assert hashlib.sha256(first[1]).digest() == expected[row["first_seq"] - 1]
        starts.append(time.monotonic_ns() - start)
    a = audit(root, full_verify=True)
    print(
        json.dumps(
            dict(
                codec=codec,
                resources=resources(),
                scope="recorded WS bytes, burst replay, no network",
                count=len(data),
                bytes=sum(len(x[2]) for x in data),
                stored=sum(r["size_bytes"] for r in rows),
                logical=sum(r["logical_bytes"] for r in rows),
                wall_s=seconds,
                cpu_s=cpu,
                cpu_pct_one_core=100 * cpu / seconds,
                write_records_s=len(data) / seconds,
                producer_pauses=wait,
                stats=stats,
                strict_local_replay_seconds=replay_s,
                mismatches=mismatch,
                random_verified_read_ns=starts,
                hash_checks=a["hash_checks"],
                coverage=a["manifest_coverage_of_physical_final_files"],
                unresolved=len(a["unresolved_unindexed_artifacts"]),
            ),
            indent=2,
        )
    )
    assert (
        not mismatch
        and not stats["failure"]
        and a["hash_checks"]["matched"] == len(rows)
    )


if __name__ == "__main__":
    run(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
