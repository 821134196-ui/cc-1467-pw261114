#!/usr/bin/env bash
# One-shot verification for the granularity bridge lab.
# Runs: crash-point matrix + 60 randomized campaigns + real SIGKILL subprocess
# test + space sweep. All artifacts land in results/.
set -euo pipefail

cd "$(dirname "$0")/.."

PY="${PYTHON:-python3}"

echo "== [1/4] byte-compile =="
$PY -m compileall -q bridge_lab tests

echo "== [2/4] crash matrix + 60 seeded campaigns (~6 min, fsync-heavy) =="
$PY tests/run_chaos.py "${SEEDS:-60}"

echo "== [3/4] real subprocess SIGKILL end-to-end test (~15 s) =="
$PY tests/test_subprocess_chaos.py

echo "== [4/4] space measurement sweep =="
$PY -m bridge_lab.space_bench | tee results/space_table.txt

echo
echo "ALL CHECKS COMPLETE"
echo "  results/chaos_report.json   (matrix + seeds)"
echo "  results/chaos_failures.json (only if failures)"
echo "  results/space_report.json"
echo "  /tmp/bl-subproc-*           (subprocess test workspace, path printed)"
