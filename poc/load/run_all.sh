#!/usr/bin/env bash
# Runs every load scenario against the local stack, then the hot-location scenario again with a
# tuned contention policy (API restarted with different env). Results: load/results/*.json
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PYTHON:-python}
restart_api() { docker compose up -d --wait api >/dev/null; }
CONTENTION_BASE_MS=10 CONTENTION_CAP_MS=250 CONTENTION_MAX_ATTEMPTS=8 restart_api
for s in devices-10 devices-50 devices-100 shift-change-burst duplicate-submissions reconnect-storm hot-location devices-500; do
  echo "== $s"; $PY load/loadtest.py --scenario "$s" --label "$s" > /dev/null
done
echo "== hot-location (tuned contention policy)"
CONTENTION_BASE_MS=25 CONTENTION_CAP_MS=1000 CONTENTION_MAX_ATTEMPTS=12 restart_api
$PY load/loadtest.py --scenario hot-location --label hot-location-tuned > /dev/null
CONTENTION_BASE_MS=10 CONTENTION_CAP_MS=250 CONTENTION_MAX_ATTEMPTS=8 restart_api
$PY load/summarize.py
