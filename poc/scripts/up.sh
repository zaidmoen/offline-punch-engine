#!/usr/bin/env bash
# Start the local POC stack. --powersync also starts a self-hosted PowerSync service.
set -euo pipefail
cd "$(dirname "$0")/.."
profile=()
[[ "${1:-}" == "--powersync" ]] && profile=(--profile powersync)
docker compose "${profile[@]}" up -d --build --wait
curl -fsS "http://127.0.0.1:${API_HOST_PORT:-18080}/health" && echo
