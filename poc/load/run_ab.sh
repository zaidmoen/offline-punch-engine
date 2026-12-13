#!/usr/bin/env bash
# Controlled A/B on a fresh stack with nothing else running. Two repetitions, configurations
# alternated within each repetition to limit drift. Results: load/results/*.json
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PYTHON:-python}
api() { BATCH_READS=$1 CONTENTION_BASE_MS=$2 CONTENTION_CAP_MS=$3 CONTENTION_MAX_ATTEMPTS=$4 docker compose up -d --wait api >/dev/null; }
for rep in 1 2; do
  api 0 10 250 8;   $PY load/loadtest.py --scenario hot-location   --label "hot-location_sequential-reads_r$rep" >/dev/null
  api 1 10 250 8;   $PY load/loadtest.py --scenario hot-location   --label "hot-location_batched-reads_r$rep" >/dev/null
  api 0 25 1000 12; $PY load/loadtest.py --scenario hot-location   --label "hot-location_sequential-reads_long-backoff_r$rep" >/dev/null
  api 0 10 250 8;   $PY load/loadtest.py --scenario devices-100    --label "devices-100_sequential-reads_r$rep" >/dev/null
  api 1 10 250 8;   $PY load/loadtest.py --scenario devices-100    --label "devices-100_batched-reads_r$rep" >/dev/null
  api 0 10 250 8;   $PY load/loadtest.py --scenario reconnect-storm --label "reconnect-storm_sequential-reads_r$rep" >/dev/null
  api 1 10 250 8;   $PY load/loadtest.py --scenario reconnect-storm --label "reconnect-storm_batched-reads_r$rep" >/dev/null
done
api 1 10 250 8
$PY load/summarize.py
