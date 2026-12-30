#!/bin/sh
# Wrapper: starts both echo servers and runs scripts/bench_e2e.py (alternating rounds, medians).
set -e
cd "$(dirname "$0")/.."
exec python3 scripts/bench_e2e.py
