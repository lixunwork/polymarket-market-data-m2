#!/usr/bin/env bash
# On Sony, inside the independent checkout. All checks are finite.
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate
export PYTHONPATH=src
test -d diagnostics && test -d data
dir=$(mktemp -d diagnostics/check.XXXXXXXX)
echo "$dir"
python scripts/reference_check.py >"$dir/reference.json"
python scripts/isolation.py "$dir/run" config/sony-check.json --checkpoint | tee "$dir/run.json"
for codec in zstd1 zstd3; do
  python benchmarks/recorded.py "$dir/run/raw" "$dir/$codec" "$codec" >"$dir/$codec.json"
done
python benchmarks/recovery.py "$dir/faults" >"$dir/recovery.json"
python scripts/budget.py "$dir/run" "$dir/run/derived" >"$dir/budget.json"
python scripts/review.py "$dir/run" "$dir/offline" >"$dir/review.json"
