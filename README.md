# Polymarket Market Data Recorder (M2)

A high-reliability market-data recording system for [Polymarket](https://polymarket.com),
built for researchers who need order-book history they can actually trust.

Most Polymarket data tools poll REST endpoints or keep parsed snapshots in memory.
When the process crashes, the gap is silent and the dataset is quietly wrong.
M2 takes the opposite approach: **capture first, parse later, and prove what you captured.**

## Why it exists

Prediction-market research lives or dies on data quality. A single dropped
WebSocket frame, a stale quote, or a market that expired mid-recording can
invalidate a backtest without leaving any trace. M2 was built to make every
one of those failure modes visible, countable, and recoverable.

## Design

M2 is split into two decoupled layers:

- **L0 — raw capture.** Exact WebSocket message and REST response bytes are
  written to immutable binary segments with per-payload and per-segment
  SHA-256 digests. No parsing, no order-book logic, and no strategy code runs
  on the hot path. A SQLite WAL manifest tracks every segment through a
  prepare/commit protocol, so a crash can never leave a half-written segment
  looking valid.
- **L1 — parsing and reconstruction.** A separate processor replays committed
  segments, rebuilds order books, and grades every event by data quality.
  Because L1 works from the raw bytes, parsing bugs can be fixed and the
  dataset rebuilt — the original evidence is never lost.

Around those layers sit market discovery and rotation (short-lived markets
expire and are replaced automatically), a health monitor with operational
guardrails, crash recovery with quarantine for corrupt or orphaned segments,
and a full audit command that verifies digests, sequence continuity, and
manifest consistency.

## Features

- Byte-exact raw capture of Polymarket CLOB WebSocket and REST traffic
- Immutable segments + transactional SQLite manifest; zero orphan segments by design
- Crash recovery: interrupted sessions, prepared segments, and corrupt files
  are detected, quarantined, and reported — never silently merged
- Order-book reconstruction with explicit data-quality grading per event
- Automatic market discovery, selection, and rotation for short-cycle markets
- Health monitoring with fail-stop guardrails (disk reserve, stale feeds,
  queue backpressure)
- Deterministic replay and audit tooling for reproducible research datasets
- Pure Python 3.12+ standard library core — no runtime dependencies
- Extensive test suite covering storage, recovery, order books, monitoring,
  and end-to-end trial runs
- No trading code and no credentials anywhere in the repository

## Quick start

```sh
git clone https://github.com/lixunwork/polymarket-market-data-m2.git
cd polymarket-market-data-m2
python3 -m venv .venv

# Run the test suite
PYTHONPATH=src .venv/bin/python -m unittest discover -s tests -v

# Run a local recording benchmark into an isolated directory
PYTHONPATH=src .venv/bin/python benchmarks/run.py --rate 200 --seconds 5 --root local-data/repro-200

# Audit what was recorded (read-only; verifies digests and manifest)
PYTHONPATH=src .venv/bin/python -m m2.cli audit local-data/repro-200 --verify
```

`scripts/bootstrap.sh` sets up an isolated virtual environment and runs the
tests in one step. Production entry points are `python -m m2.service`
(recorder), `python -m m2.processor` (L1), and `python -m m2.monitor`,
configured via JSON files in `config/`.

## Repository layout

| Path | Contents |
| --- | --- |
| `src/m2/` | Recorder, storage, order book, processor, monitor, audit, CLI |
| `tests/` | Unit and integration tests, including crash-recovery drills |
| `benchmarks/` | Throughput and storage-budget benchmarks |
| `scripts/` | Trial runners, preflight checks, forensic and audit tools |
| `config/` | Example recorder configurations |
| `docs/` | Architecture, data dictionary, engineering notes, operations |

## Documentation

- [Architecture and durability contract](docs/architecture.md)
- [Data dictionary](docs/data-dictionary.md)
- [Engineering notes and data-quality definitions](docs/engineering.md)
- [Operations: deploy, stop, recover, roll back](docs/operations.md)

## Status

Actively developed and maintained. The recorder is undergoing long-duration
engineering trials against live Polymarket feeds, with a focus on crash
recovery, market rotation, and verifiable data-quality accounting. APIs and
on-disk formats may still change.

## Contributing

Issues and pull requests are welcome — especially around data-quality
definitions, recovery edge cases, and additional reference-price sources.

## License

[MIT](LICENSE)
