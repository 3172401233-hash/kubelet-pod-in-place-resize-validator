#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q pod_resize_validator tests
python3 -m unittest discover -s tests -p 'test_*.py' -v

mkdir -p artifacts
python3 run_acceptance.py --output artifacts/pod-resize-acceptance.json --strict
python3 -m pod_resize_validator --quick --output artifacts/pod-resize-quick.json

echo "All pod resize validator checks passed."
