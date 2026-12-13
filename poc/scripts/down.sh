#!/usr/bin/env bash
# Stop the stack and delete all local data (DynamoDB Local is in-memory; PostgreSQL volume is anonymous).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile powersync down -v
