#!/usr/bin/env bash
# Backend unit + integration tests (needs dynamodb + postgres), then e2e tests (needs full stack).
set -euo pipefail
cd "$(dirname "$0")/.."
python -m pytest -q -p no:warnings backend/tests "$@"
python -m pytest -q -p no:warnings -s e2e "$@"
