"""Optional offline comparison of the recorded, unmodified online L1 timing ledger."""

import argparse, gzip, csv, hashlib, json, time
from pathlib import Path


def measure(src, out):
    import pyarrow as pa
    import pyarrow.parquet as pq

    numeric = set(
        "seq recv_ns recv_mono dequeued fsync_ns fsync_mono applied_ns applied_mono offset_ns processing_ns accepted".split()
    )
    with gzip.open(src, "rt", newline="") as f:
        reader = csv.DictReader(f)
        rows = [
            {k: (int(v) if v else None) if k in numeric else v for k, v in r.items()}
            for r in reader
        ]
    table = pa.Table.from_pylist(rows)
    before = time.process_time()
    pq.write_table(
        table,
        out,
        compression="zstd",
        compression_level=1,
        row_group_size=32768,
        use_dictionary=["session", "source", "kind", "conn"],
    )
    cpu = time.process_time() - before
    if not table.equals(pq.read_table(out)):
        raise ValueError("parquet columns differ")
    return dict(
        rows=len(rows),
        columns=table.num_columns,
        source_bytes=src.stat().st_size,
        parquet_bytes=out.stat().st_size,
        sha256=hashlib.sha256(out.read_bytes()).hexdigest(),
        cpu_seconds=cpu,
        pyarrow=pa.__version__,
        exact_typed_roundtrip=True,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("frames", type=Path)
    p.add_argument("out", type=Path)
    a = p.parse_args()
    if a.out.exists():
        p.error("choose new output")
    print(json.dumps(measure(a.frames, a.out), indent=2))
