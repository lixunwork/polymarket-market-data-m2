#!/usr/bin/env bash
# Isolated developer environment only; no system packages or services changed.
set -eu
cd "$(dirname "$0")/.."
umask 077
mkdir -p local-data/tmp
export TMPDIR="$PWD/local-data/tmp"
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-probe.txt
PYTHONPATH=src .venv/bin/python -c 'from m2.codec import libzstd; print(libzstd().ZSTD_versionString().decode())'
PYTHONPATH=src .venv/bin/python -m unittest discover -s tests -v
